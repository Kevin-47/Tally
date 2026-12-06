// Author: kevingeorge
//
// Package disputes implements post-capture Refunds and Chargeback Disputes
// (escrow holds on merchant funds, resolved as won/void or lost/settled).
package disputes

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mkmbhs/ledger"
)

type DisputeStatus string

const (
	DisputeOpen DisputeStatus = "open"
	DisputeWon  DisputeStatus = "won"
	DisputeLost DisputeStatus = "lost"
)

var (
	ErrDisputeNotFound = errors.New("disputes: dispute not found")
	ErrDisputeResolved = errors.New("disputes: dispute already resolved")
	ErrInvalidOutcome  = errors.New("disputes: outcome must be 'won' or 'lost'")
	ErrInvalidRequest  = errors.New("disputes: idempotency_key, accounts, and positive amount are required")
)

type Refund struct {
	ID             string    `json:"id"`
	IdempotencyKey string    `json:"idempotency_key"`
	OrderID        string    `json:"order_id,omitempty"`
	TransferID     string    `json:"transfer_id"`
	Amount         int64     `json:"amount"`
	Currency       string    `json:"currency"`
	Reason         string    `json:"reason,omitempty"`
	Status         string    `json:"status"`
	CreatedAt      time.Time `json:"created_at"`
}

type Dispute struct {
	ID             string        `json:"id"`
	IdempotencyKey string        `json:"idempotency_key"`
	OrderID        string        `json:"order_id,omitempty"`
	MerchantID     string        `json:"merchant_id"`
	CustomerID     string        `json:"customer_id"`
	Amount         int64         `json:"amount"`
	Currency       string        `json:"currency"`
	HoldID         string        `json:"hold_id,omitempty"`
	TransferID     string        `json:"transfer_id,omitempty"`
	Reason         string        `json:"reason,omitempty"`
	Status         DisputeStatus `json:"status"`
	CreatedAt      time.Time     `json:"created_at"`
	ResolvedAt     *time.Time    `json:"resolved_at,omitempty"`
}

type RefundRequest struct {
	IdempotencyKey string
	OrderID        string
	MerchantID     string
	CustomerID     string
	Amount         int64
	Reason         string
}

type OpenDisputeRequest struct {
	IdempotencyKey string
	OrderID        string
	MerchantID     string
	CustomerID     string
	Amount         int64
	Reason         string
}

type Store interface {
	SaveRefund(ctx context.Context, r Refund) (Refund, error)
	SaveDispute(ctx context.Context, d Dispute) (Dispute, error)
	GetDispute(ctx context.Context, id string) (Dispute, bool, error)
	UpdateDispute(ctx context.Context, d Dispute) error
	ListDisputes(ctx context.Context, limit int) ([]Dispute, error)
}

type LedgerClient interface {
	CreateAccount(ctx context.Context, id, currency string, opening ledger.Money) error
	Account(ctx context.Context, id string) (ledger.Account, error)
	Transfer(ctx context.Context, req ledger.TransferRequest) (ledger.Transfer, error)
	Authorize(ctx context.Context, req ledger.AuthorizeRequest) (ledger.Hold, error)
	Capture(ctx context.Context, req ledger.CaptureRequest) (ledger.Transfer, error)
	Void(ctx context.Context, holdID string) (ledger.Hold, error)
}

type Service struct {
	store  Store
	ledger LedgerClient
}

func New(store Store, led LedgerClient) *Service {
	return &Service{store: store, ledger: led}
}

func (s *Service) Refund(ctx context.Context, req RefundRequest) (Refund, error) {
	if req.IdempotencyKey == "" || req.MerchantID == "" || req.CustomerID == "" || req.Amount <= 0 {
		return Refund{}, ErrInvalidRequest
	}
	tr, err := s.ledger.Transfer(ctx, ledger.TransferRequest{
		IdempotencyKey: "refund-" + req.IdempotencyKey,
		FromAccountID:  req.MerchantID,
		ToAccountID:    req.CustomerID,
		Amount:         ledger.Money(req.Amount),
	})
	if err != nil {
		return Refund{}, err
	}
	return s.store.SaveRefund(ctx, Refund{
		ID:             newID(),
		IdempotencyKey: req.IdempotencyKey,
		OrderID:        req.OrderID,
		TransferID:     tr.ID,
		Amount:         req.Amount,
		Currency:       tr.Currency,
		Reason:         req.Reason,
		Status:         "posted",
		CreatedAt:      time.Now().UTC(),
	})
}

func (s *Service) OpenDispute(ctx context.Context, req OpenDisputeRequest) (Dispute, error) {
	if req.IdempotencyKey == "" || req.MerchantID == "" || req.CustomerID == "" || req.Amount <= 0 {
		return Dispute{}, ErrInvalidRequest
	}
	merch, err := s.ledger.Account(ctx, req.MerchantID)
	if err != nil {
		return Dispute{}, err
	}
	escrowID := "dispute:escrow:" + strings.ToUpper(merch.Currency)
	_ = s.ledger.CreateAccount(ctx, escrowID, merch.Currency, 0)

	hold, err := s.ledger.Authorize(ctx, ledger.AuthorizeRequest{
		IdempotencyKey: "dispute-hold-" + req.IdempotencyKey,
		FromAccountID:  req.MerchantID,
		ToAccountID:    escrowID,
		Amount:         ledger.Money(req.Amount),
	})
	if err != nil {
		return Dispute{}, err
	}
	return s.store.SaveDispute(ctx, Dispute{
		ID:             newID(),
		IdempotencyKey: req.IdempotencyKey,
		OrderID:        req.OrderID,
		MerchantID:     req.MerchantID,
		CustomerID:     req.CustomerID,
		Amount:         req.Amount,
		Currency:       merch.Currency,
		HoldID:         hold.ID,
		Reason:         req.Reason,
		Status:         DisputeOpen,
		CreatedAt:      time.Now().UTC(),
	})
}

func (s *Service) ResolveDispute(ctx context.Context, id, outcome string) (Dispute, error) {
	d, ok, err := s.store.GetDispute(ctx, id)
	if err != nil {
		return Dispute{}, err
	}
	if !ok {
		return Dispute{}, ErrDisputeNotFound
	}
	if d.Status != DisputeOpen {
		return Dispute{}, ErrDisputeResolved
	}

	switch strings.ToLower(outcome) {
	case "won":
		if _, err := s.ledger.Void(ctx, d.HoldID); err != nil {
			return Dispute{}, err
		}
		d.Status = DisputeWon
	case "lost":
		tr, err := s.ledger.Capture(ctx, ledger.CaptureRequest{
			IdempotencyKey: "dispute-cap-" + d.ID,
			HoldID:         d.HoldID,
			Amount:         ledger.Money(d.Amount),
		})
		if err != nil {
			return Dispute{}, err
		}
		// Forward captured escrow funds to the customer.
		escrowID := "dispute:escrow:" + strings.ToUpper(d.Currency)
		custTr, err := s.ledger.Transfer(ctx, ledger.TransferRequest{
			IdempotencyKey: "dispute-payout-" + d.ID,
			FromAccountID:  escrowID,
			ToAccountID:    d.CustomerID,
			Amount:         ledger.Money(d.Amount),
		})
		if err != nil {
			return Dispute{}, err
		}
		_ = tr
		d.TransferID = custTr.ID
		d.Status = DisputeLost
	default:
		return Dispute{}, ErrInvalidOutcome
	}

	now := time.Now().UTC()
	d.ResolvedAt = &now
	if err := s.store.UpdateDispute(ctx, d); err != nil {
		return Dispute{}, err
	}
	return d, nil
}

func (s *Service) ListDisputes(ctx context.Context, limit int) ([]Dispute, error) {
	return s.store.ListDisputes(ctx, limit)
}

// MemStore is an in-memory Store for unit tests.
type MemStore struct {
	mu       sync.RWMutex
	refunds  map[string]Refund
	disputes map[string]Dispute
}

func NewMemStore() *MemStore {
	return &MemStore{
		refunds:  make(map[string]Refund),
		disputes: make(map[string]Dispute),
	}
}

func (m *MemStore) SaveRefund(_ context.Context, r Refund) (Refund, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.refunds[r.IdempotencyKey]; ok {
		return cur, nil
	}
	m.refunds[r.IdempotencyKey] = r
	return r, nil
}

func (m *MemStore) SaveDispute(_ context.Context, d Dispute) (Dispute, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, cur := range m.disputes {
		if cur.IdempotencyKey == d.IdempotencyKey {
			return cur, nil
		}
	}
	m.disputes[d.ID] = d
	return d, nil
}

func (m *MemStore) GetDispute(_ context.Context, id string) (Dispute, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	d, ok := m.disputes[id]
	return d, ok, nil
}

func (m *MemStore) UpdateDispute(_ context.Context, d Dispute) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.disputes[d.ID]; !ok {
		return ErrDisputeNotFound
	}
	m.disputes[d.ID] = d
	return nil
}

func (m *MemStore) ListDisputes(_ context.Context, limit int) ([]Dispute, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Dispute
	for _, d := range m.disputes {
		out = append(out, d)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// PGStore persists refunds and disputes in PostgreSQL.
type PGStore struct {
	pool *pgxpool.Pool
}

func NewPGStore(pool *pgxpool.Pool) *PGStore { return &PGStore{pool: pool} }

func (p *PGStore) SaveRefund(ctx context.Context, r Refund) (Refund, error) {
	err := p.pool.QueryRow(ctx, `
		INSERT INTO refunds (id, idempotency_key, order_id, transfer_id, amount, currency, reason, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
		RETURNING id, created_at`,
		r.ID, r.IdempotencyKey, r.OrderID, r.TransferID, r.Amount, r.Currency, r.Reason, r.Status,
	).Scan(&r.ID, &r.CreatedAt)
	return r, err
}

func (p *PGStore) SaveDispute(ctx context.Context, d Dispute) (Dispute, error) {
	err := p.pool.QueryRow(ctx, `
		INSERT INTO disputes (id, idempotency_key, order_id, merchant_id, customer_id, amount, currency, hold_id, reason, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
		RETURNING id, created_at`,
		d.ID, d.IdempotencyKey, d.OrderID, d.MerchantID, d.CustomerID, d.Amount, d.Currency, d.HoldID, d.Reason, string(d.Status),
	).Scan(&d.ID, &d.CreatedAt)
	return d, err
}

func (p *PGStore) GetDispute(ctx context.Context, id string) (Dispute, bool, error) {
	var d Dispute
	err := p.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, order_id, merchant_id, customer_id, amount, currency, hold_id, transfer_id, reason, status, created_at, resolved_at
		FROM disputes WHERE id = $1`, id).Scan(
		&d.ID, &d.IdempotencyKey, &d.OrderID, &d.MerchantID, &d.CustomerID, &d.Amount, &d.Currency,
		&d.HoldID, &d.TransferID, &d.Reason, &d.Status, &d.CreatedAt, &d.ResolvedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Dispute{}, false, nil
	}
	return d, err == nil, err
}

func (p *PGStore) UpdateDispute(ctx context.Context, d Dispute) error {
	tag, err := p.pool.Exec(ctx, `
		UPDATE disputes SET status = $2, transfer_id = $3, resolved_at = $4 WHERE id = $1`,
		d.ID, string(d.Status), d.TransferID, d.ResolvedAt)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrDisputeNotFound
	}
	return nil
}

func (p *PGStore) ListDisputes(ctx context.Context, limit int) ([]Dispute, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, idempotency_key, order_id, merchant_id, customer_id, amount, currency, hold_id, transfer_id, reason, status, created_at, resolved_at
		FROM disputes ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Dispute
	for rows.Next() {
		var d Dispute
		if err := rows.Scan(&d.ID, &d.IdempotencyKey, &d.OrderID, &d.MerchantID, &d.CustomerID, &d.Amount, &d.Currency,
			&d.HoldID, &d.TransferID, &d.Reason, &d.Status, &d.CreatedAt, &d.ResolvedAt); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
