// Author: kevingeorge
package fraud

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ReviewStatus tracks human-in-the-loop analyst disposition for flagged txns.
type ReviewStatus string

const (
	ReviewPending  ReviewStatus = "pending"
	ReviewApproved ReviewStatus = "approved" // false positive -> label=0 for retraining
	ReviewRejected ReviewStatus = "rejected" // confirmed fraud -> label=1 for retraining
)

var ErrReviewNotFound = errors.New("fraud: review record not found")

// ReviewRecord is a persisted fraud assessment awaiting or having received
// analyst disposition.
type ReviewRecord struct {
	ID             string       `json:"id"`
	IdempotencyKey string       `json:"idempotency_key"`
	Operation      string       `json:"operation"`
	FromAccountID  string       `json:"from_account_id"`
	ToAccountID    string       `json:"to_account_id"`
	Amount         int64        `json:"amount"`
	Currency       string       `json:"currency"`
	Score          int          `json:"score"`
	Decision       Decision     `json:"decision"`
	Signals        []Signal     `json:"signals"`
	ReviewStatus   ReviewStatus `json:"review_status"`
	AnalystNote    string       `json:"analyst_note,omitempty"`
	CreatedAt      time.Time    `json:"created_at"`
	ReviewedAt     *time.Time   `json:"reviewed_at,omitempty"`
}

// TrainingExample is a labeled record exported for ML retraining in fraud-sidecar.
type TrainingExample struct {
	ID            string   `json:"id"`
	Operation     string   `json:"operation"`
	FromAccountID string   `json:"from_account_id"`
	ToAccountID   string   `json:"to_account_id"`
	Amount        int64    `json:"amount"`
	Currency      string   `json:"currency"`
	Score         int      `json:"score"`
	Signals       []Signal `json:"signals"`
	Label         int      `json:"label"` // 1 = fraud (rejected), 0 = legitimate (approved)
}

// ReviewStore persists flagged fraud assessments and analyst dispositions.
type ReviewStore interface {
	SaveAssessment(ctx context.Context, tx TransactionContext, a Assessment) (ReviewRecord, error)
	ListReviews(ctx context.Context, status ReviewStatus, limit int) ([]ReviewRecord, error)
	ResolveReview(ctx context.Context, id string, status ReviewStatus, note string) (ReviewRecord, error)
	ExportDataset(ctx context.Context, limit int) ([]TrainingExample, error)
}

// MemReviewStore is an in-memory ReviewStore for unit tests.
type MemReviewStore struct {
	mu      sync.RWMutex
	records map[string]ReviewRecord
	order   []string
}

func NewMemReviewStore() *MemReviewStore {
	return &MemReviewStore{records: make(map[string]ReviewRecord)}
}

func (m *MemReviewStore) SaveAssessment(_ context.Context, tx TransactionContext, a Assessment) (ReviewRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec := ReviewRecord{
		ID:             newReviewID(),
		IdempotencyKey: tx.IdempotencyKey,
		Operation:      string(tx.Operation),
		FromAccountID:  tx.FromAccountID,
		ToAccountID:    tx.ToAccountID,
		Amount:         tx.Amount,
		Currency:       tx.Currency,
		Score:          a.Score,
		Decision:       a.Decision,
		Signals:        append([]Signal(nil), a.Signals...),
		ReviewStatus:   ReviewPending,
		CreatedAt:      time.Now().UTC(),
	}
	m.records[rec.ID] = rec
	m.order = append(m.order, rec.ID)
	return rec, nil
}

func (m *MemReviewStore) ListReviews(_ context.Context, status ReviewStatus, limit int) ([]ReviewRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []ReviewRecord
	for i := len(m.order) - 1; i >= 0; i-- {
		rec := m.records[m.order[i]]
		if status != "" && rec.ReviewStatus != status {
			continue
		}
		out = append(out, rec)
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *MemReviewStore) ResolveReview(_ context.Context, id string, status ReviewStatus, note string) (ReviewRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.records[id]
	if !ok {
		return ReviewRecord{}, ErrReviewNotFound
	}
	now := time.Now().UTC()
	rec.ReviewStatus = status
	rec.AnalystNote = note
	rec.ReviewedAt = &now
	m.records[id] = rec
	return rec, nil
}

func (m *MemReviewStore) ExportDataset(_ context.Context, limit int) ([]TrainingExample, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []TrainingExample
	for _, id := range m.order {
		rec := m.records[id]
		if rec.ReviewStatus == ReviewPending {
			continue
		}
		label := 0
		if rec.ReviewStatus == ReviewRejected {
			label = 1
		}
		out = append(out, TrainingExample{
			ID:            rec.ID,
			Operation:     rec.Operation,
			FromAccountID: rec.FromAccountID,
			ToAccountID:   rec.ToAccountID,
			Amount:        rec.Amount,
			Currency:      rec.Currency,
			Score:         rec.Score,
			Signals:       rec.Signals,
			Label:         label,
		})
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

// PGReviewStore persists fraud assessments in PostgreSQL (fraud_assessments).
type PGReviewStore struct {
	pool *pgxpool.Pool
}

func NewPGReviewStore(pool *pgxpool.Pool) *PGReviewStore {
	return &PGReviewStore{pool: pool}
}

func (p *PGReviewStore) SaveAssessment(ctx context.Context, tx TransactionContext, a Assessment) (ReviewRecord, error) {
	sigJSON, _ := json.Marshal(a.Signals)
	rec := ReviewRecord{
		ID:             newReviewID(),
		IdempotencyKey: tx.IdempotencyKey,
		Operation:      string(tx.Operation),
		FromAccountID:  tx.FromAccountID,
		ToAccountID:    tx.ToAccountID,
		Amount:         tx.Amount,
		Currency:       tx.Currency,
		Score:          a.Score,
		Decision:       a.Decision,
		Signals:        a.Signals,
		ReviewStatus:   ReviewPending,
	}
	if rec.Currency == "" {
		rec.Currency = "USD"
	}
	err := p.pool.QueryRow(ctx, `
		INSERT INTO fraud_assessments (id, idempotency_key, operation, from_account_id, to_account_id, amount, currency, score, decision, signals, review_status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 'pending')
		RETURNING created_at`,
		rec.ID, rec.IdempotencyKey, rec.Operation, rec.FromAccountID, rec.ToAccountID,
		rec.Amount, rec.Currency, rec.Score, string(rec.Decision), sigJSON,
	).Scan(&rec.CreatedAt)
	return rec, err
}

func (p *PGReviewStore) ListReviews(ctx context.Context, status ReviewStatus, limit int) ([]ReviewRecord, error) {
	if limit <= 0 {
		limit = 100
	}
	var rows pgx.Rows
	var err error
	if status != "" {
		rows, err = p.pool.Query(ctx, `
			SELECT id, idempotency_key, operation, from_account_id, to_account_id, amount, currency, score, decision, signals, review_status, analyst_note, created_at, reviewed_at
			FROM fraud_assessments
			WHERE review_status = $1
			ORDER BY created_at DESC
			LIMIT $2`, string(status), limit)
	} else {
		rows, err = p.pool.Query(ctx, `
			SELECT id, idempotency_key, operation, from_account_id, to_account_id, amount, currency, score, decision, signals, review_status, analyst_note, created_at, reviewed_at
			FROM fraud_assessments
			ORDER BY created_at DESC
			LIMIT $1`, limit)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []ReviewRecord
	for rows.Next() {
		var r ReviewRecord
		var sigRaw []byte
		if err := rows.Scan(&r.ID, &r.IdempotencyKey, &r.Operation, &r.FromAccountID, &r.ToAccountID,
			&r.Amount, &r.Currency, &r.Score, &r.Decision, &sigRaw, &r.ReviewStatus, &r.AnalystNote,
			&r.CreatedAt, &r.ReviewedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(sigRaw, &r.Signals)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PGReviewStore) ResolveReview(ctx context.Context, id string, status ReviewStatus, note string) (ReviewRecord, error) {
	var r ReviewRecord
	var sigRaw []byte
	err := p.pool.QueryRow(ctx, `
		UPDATE fraud_assessments
		SET review_status = $2, analyst_note = $3, reviewed_at = now()
		WHERE id = $1
		RETURNING id, idempotency_key, operation, from_account_id, to_account_id, amount, currency, score, decision, signals, review_status, analyst_note, created_at, reviewed_at`,
		id, string(status), note).Scan(
		&r.ID, &r.IdempotencyKey, &r.Operation, &r.FromAccountID, &r.ToAccountID,
		&r.Amount, &r.Currency, &r.Score, &r.Decision, &sigRaw, &r.ReviewStatus, &r.AnalystNote,
		&r.CreatedAt, &r.ReviewedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReviewRecord{}, ErrReviewNotFound
	}
	if err != nil {
		return ReviewRecord{}, err
	}
	_ = json.Unmarshal(sigRaw, &r.Signals)
	return r, nil
}

func (p *PGReviewStore) ExportDataset(ctx context.Context, limit int) ([]TrainingExample, error) {
	if limit <= 0 {
		limit = 500
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, operation, from_account_id, to_account_id, amount, currency, score, signals, review_status
		FROM fraud_assessments
		WHERE review_status IN ('approved', 'rejected')
		ORDER BY reviewed_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []TrainingExample
	for rows.Next() {
		var ex TrainingExample
		var sigRaw []byte
		var st ReviewStatus
		if err := rows.Scan(&ex.ID, &ex.Operation, &ex.FromAccountID, &ex.ToAccountID,
			&ex.Amount, &ex.Currency, &ex.Score, &sigRaw, &st); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(sigRaw, &ex.Signals)
		if st == ReviewRejected {
			ex.Label = 1
		}
		out = append(out, ex)
	}
	return out, rows.Err()
}

func newReviewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
