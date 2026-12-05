// Author: kevingeorge
package order

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore is a PostgreSQL-backed order Store that writes order lifecycle events
// to the transactional outbox in the same DB transaction as state updates.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore returns a PGStore backed by pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

func (p *PGStore) CreateOrder(ctx context.Context, o Order) (Order, bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Order{}, false, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var cur Order
	err = tx.QueryRow(ctx, `
		SELECT id, idempotency_key, customer_account_id, merchant_account_id, sku, quantity, amount, currency, status,
		       reservation_id, hold_id, capture_transfer_id, failure_reason, created_at, updated_at
		FROM orders
		WHERE idempotency_key = $1`, o.IdempotencyKey).Scan(
		&cur.ID, &cur.IdempotencyKey, &cur.CustomerAccountID, &cur.MerchantAccountID,
		&cur.SKU, &cur.Quantity, &cur.Amount, &cur.Currency, &cur.Status,
		&cur.ReservationID, &cur.HoldID, &cur.CaptureTransferID, &cur.FailureReason,
		&cur.CreatedAt, &cur.UpdatedAt)
	if err == nil {
		if cur.CustomerAccountID != o.CustomerAccountID || cur.MerchantAccountID != o.MerchantAccountID ||
			cur.SKU != o.SKU || cur.Quantity != o.Quantity || cur.Amount != o.Amount {
			return Order{}, false, ErrIdempotencyConflict
		}
		return cur, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Order{}, false, err
	}

	if o.ID == "" {
		o.ID = newID()
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO orders (id, idempotency_key, customer_account_id, merchant_account_id, sku, quantity, amount, currency, status)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		RETURNING created_at, updated_at`,
		o.ID, o.IdempotencyKey, o.CustomerAccountID, o.MerchantAccountID,
		o.SKU, o.Quantity, o.Amount, o.Currency, string(o.Status),
	).Scan(&o.CreatedAt, &o.UpdatedAt)
	if err != nil {
		return Order{}, false, err
	}
	if err := insertOutbox(ctx, tx, "order.created", o.ID, o); err != nil {
		return Order{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Order{}, false, err
	}
	return o, false, nil
}

func (p *PGStore) GetOrder(ctx context.Context, id string) (Order, bool, error) {
	var o Order
	err := p.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, customer_account_id, merchant_account_id, sku, quantity, amount, currency, status,
		       reservation_id, hold_id, capture_transfer_id, failure_reason, created_at, updated_at
		FROM orders
		WHERE id = $1`, id).Scan(
		&o.ID, &o.IdempotencyKey, &o.CustomerAccountID, &o.MerchantAccountID,
		&o.SKU, &o.Quantity, &o.Amount, &o.Currency, &o.Status,
		&o.ReservationID, &o.HoldID, &o.CaptureTransferID, &o.FailureReason,
		&o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, false, nil
	}
	if err != nil {
		return Order{}, false, err
	}
	return o, true, nil
}

func (p *PGStore) UpdateOrder(ctx context.Context, o Order, eventType string) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	err = tx.QueryRow(ctx, `
		UPDATE orders
		SET status = $2,
		    reservation_id = $3,
		    hold_id = $4,
		    capture_transfer_id = $5,
		    failure_reason = $6,
		    updated_at = now()
		WHERE id = $1
		RETURNING updated_at`,
		o.ID, string(o.Status), o.ReservationID, o.HoldID, o.CaptureTransferID, o.FailureReason,
	).Scan(&o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrOrderNotFound
	}
	if err != nil {
		return err
	}
	if eventType != "" {
		if err := insertOutbox(ctx, tx, eventType, o.ID, o); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func (p *PGStore) ListInFlight(ctx context.Context, limit int) ([]Order, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, idempotency_key, customer_account_id, merchant_account_id, sku, quantity, amount, currency, status,
		       reservation_id, hold_id, capture_transfer_id, failure_reason, created_at, updated_at
		FROM orders
		WHERE status IN ('PENDING', 'RESERVED', 'AUTHORIZED', 'COMPENSATING')
		ORDER BY updated_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Order
	for rows.Next() {
		var o Order
		if err := rows.Scan(
			&o.ID, &o.IdempotencyKey, &o.CustomerAccountID, &o.MerchantAccountID,
			&o.SKU, &o.Quantity, &o.Amount, &o.Currency, &o.Status,
			&o.ReservationID, &o.HoldID, &o.CaptureTransferID, &o.FailureReason,
			&o.CreatedAt, &o.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

func (p *PGStore) RecordStep(ctx context.Context, orderID, step string, status Status, detail string) error {
	_, err := p.pool.Exec(ctx, `
		INSERT INTO saga_steps (id, order_id, step, status, detail)
		VALUES ($1, $2, $3, $4, $5)`,
		newID(), orderID, step, string(status), detail)
	return err
}

func (p *PGStore) GetSteps(ctx context.Context, orderID string) ([]SagaStep, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, order_id, step, status, detail, created_at
		FROM saga_steps
		WHERE order_id = $1
		ORDER BY created_at`, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []SagaStep
	for rows.Next() {
		var s SagaStep
		if err := rows.Scan(&s.ID, &s.OrderID, &s.Step, &s.Status, &s.Detail, &s.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func insertOutbox(ctx context.Context, tx pgx.Tx, eventType, aggID string, body any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO outbox (id, event_type, aggregate_id, payload)
		VALUES ($1, $2, $3, $4)`,
		newID(), eventType, aggID, payload)
	return err
}
