// Author: kevingeorge
package inventory

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PGStore is a PostgreSQL-backed inventory Store using SELECT ... FOR UPDATE
// for oversell prevention, FOR UPDATE SKIP LOCKED for concurrent expiry sweeps,
// and the transactional outbox for stock events.
type PGStore struct {
	pool *pgxpool.Pool
}

// NewPGStore returns a PGStore backed by pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

func (p *PGStore) CreateItem(ctx context.Context, item Item) error {
	tag, err := p.pool.Exec(ctx, `
		INSERT INTO inventory_items (sku, name, total, reserved)
		VALUES ($1, $2, $3, 0)
		ON CONFLICT (sku) DO NOTHING`,
		item.SKU, item.Name, item.Total)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	cur, err := p.GetItem(ctx, item.SKU)
	if err != nil {
		return err
	}
	if cur.Name == item.Name && cur.Total == item.Total && cur.Reserved == 0 {
		return nil
	}
	return ErrItemExists
}

func (p *PGStore) GetItem(ctx context.Context, sku string) (Item, error) {
	var it Item
	err := p.pool.QueryRow(ctx, `
		SELECT sku, name, total, reserved, version, updated_at
		FROM inventory_items
		WHERE sku = $1`, sku).Scan(
		&it.SKU, &it.Name, &it.Total, &it.Reserved, &it.Version, &it.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Item{}, ErrItemNotFound
	}
	return it, err
}

func (p *PGStore) Reserve(ctx context.Context, req ReserveRequest, now time.Time) (Reservation, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Idempotency fast-path: check if key already exists.
	var existing Reservation
	var exp *time.Time
	err = tx.QueryRow(ctx, `
		SELECT id, idempotency_key, order_id, sku, quantity, status, created_at, expires_at
		FROM inventory_reservations
		WHERE idempotency_key = $1`, req.IdempotencyKey).Scan(
		&existing.ID, &existing.IdempotencyKey, &existing.OrderID, &existing.SKU,
		&existing.Quantity, &existing.Status, &existing.CreatedAt, &exp)
	if err == nil {
		if exp != nil {
			existing.ExpiresAt = *exp
		}
		if existing.SKU != req.SKU || existing.Quantity != req.Quantity || existing.OrderID != req.OrderID {
			return Reservation{}, ErrIdempotencyConflict
		}
		return existing, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, err
	}

	// Lock the SKU row so concurrent reservations serialize and cannot oversell.
	var total, reserved int64
	err = tx.QueryRow(ctx, `
		SELECT total, reserved
		FROM inventory_items
		WHERE sku = $1
		FOR UPDATE`, req.SKU).Scan(&total, &reserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrItemNotFound
	}
	if err != nil {
		return Reservation{}, err
	}
	if total-reserved < req.Quantity {
		return Reservation{}, ErrInsufficientStock
	}

	if _, err := tx.Exec(ctx, `
		UPDATE inventory_items
		SET reserved = reserved + $2, version = version + 1, updated_at = $3
		WHERE sku = $1`, req.SKU, req.Quantity, now); err != nil {
		return Reservation{}, err
	}

	var expiresAt *time.Time
	if req.TTL > 0 {
		t := now.Add(req.TTL)
		expiresAt = &t
	}
	r := Reservation{
		ID:             newID(),
		IdempotencyKey: req.IdempotencyKey,
		OrderID:        req.OrderID,
		SKU:            req.SKU,
		Quantity:       req.Quantity,
		Status:         StatusReserved,
		CreatedAt:      now,
	}
	if expiresAt != nil {
		r.ExpiresAt = *expiresAt
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO inventory_reservations (id, idempotency_key, order_id, sku, quantity, status, created_at, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		r.ID, r.IdempotencyKey, r.OrderID, r.SKU, r.Quantity, string(r.Status), r.CreatedAt, expiresAt); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Reservation{}, ErrIdempotencyConflict
		}
		return Reservation{}, err
	}

	if err := insertOutbox(ctx, tx, "stock.reserved", r.ID, r); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return r, nil
}

func (p *PGStore) Commit(ctx context.Context, reservationID string) (Reservation, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	r, err := lockReservation(ctx, tx, reservationID)
	if err != nil {
		return Reservation{}, err
	}
	if r.Status == StatusCommitted {
		return r, nil
	}
	if r.Status == StatusExpired {
		return Reservation{}, ErrReservationExpired
	}
	if r.Status != StatusReserved {
		return Reservation{}, ErrReservationNotActive
	}

	if _, err := tx.Exec(ctx, `
		UPDATE inventory_items
		SET total = total - $2, reserved = reserved - $2, version = version + 1, updated_at = now()
		WHERE sku = $1`, r.SKU, r.Quantity); err != nil {
		return Reservation{}, err
	}
	r.Status = StatusCommitted
	if _, err := tx.Exec(ctx, `UPDATE inventory_reservations SET status = 'committed' WHERE id = $1`, r.ID); err != nil {
		return Reservation{}, err
	}
	if err := insertOutbox(ctx, tx, "stock.committed", r.ID, r); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return r, nil
}

func (p *PGStore) Release(ctx context.Context, reservationID string) (Reservation, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return Reservation{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	r, err := lockReservation(ctx, tx, reservationID)
	if err != nil {
		return Reservation{}, err
	}
	if r.Status == StatusReleased || r.Status == StatusExpired {
		return r, nil
	}
	if r.Status != StatusReserved {
		return Reservation{}, ErrReservationNotActive
	}

	if _, err := tx.Exec(ctx, `
		UPDATE inventory_items
		SET reserved = reserved - $2, version = version + 1, updated_at = now()
		WHERE sku = $1`, r.SKU, r.Quantity); err != nil {
		return Reservation{}, err
	}
	r.Status = StatusReleased
	if _, err := tx.Exec(ctx, `UPDATE inventory_reservations SET status = 'released' WHERE id = $1`, r.ID); err != nil {
		return Reservation{}, err
	}
	if err := insertOutbox(ctx, tx, "stock.released", r.ID, r); err != nil {
		return Reservation{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Reservation{}, err
	}
	return r, nil
}

func (p *PGStore) GetReservation(ctx context.Context, id string) (Reservation, bool, error) {
	var r Reservation
	var exp *time.Time
	err := p.pool.QueryRow(ctx, `
		SELECT id, idempotency_key, order_id, sku, quantity, status, created_at, expires_at
		FROM inventory_reservations
		WHERE id = $1`, id).Scan(
		&r.ID, &r.IdempotencyKey, &r.OrderID, &r.SKU,
		&r.Quantity, &r.Status, &r.CreatedAt, &exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, false, nil
	}
	if err != nil {
		return Reservation{}, false, err
	}
	if exp != nil {
		r.ExpiresAt = *exp
	}
	return r, true, nil
}

func (p *PGStore) ExpireReservations(ctx context.Context, now time.Time) (int, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, idempotency_key, order_id, sku, quantity, status, created_at, expires_at
		FROM inventory_reservations
		WHERE status = 'reserved' AND expires_at IS NOT NULL AND expires_at <= $1
		FOR UPDATE SKIP LOCKED
		LIMIT 200`, now)
	if err != nil {
		return 0, err
	}
	var expiredList []Reservation
	for rows.Next() {
		var r Reservation
		var exp *time.Time
		if err := rows.Scan(&r.ID, &r.IdempotencyKey, &r.OrderID, &r.SKU, &r.Quantity, &r.Status, &r.CreatedAt, &exp); err != nil {
			rows.Close()
			return 0, err
		}
		if exp != nil {
			r.ExpiresAt = *exp
		}
		expiredList = append(expiredList, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	for _, r := range expiredList {
		if _, err := tx.Exec(ctx, `
			UPDATE inventory_items
			SET reserved = reserved - $2, version = version + 1, updated_at = $3
			WHERE sku = $1`, r.SKU, r.Quantity, now); err != nil {
			return 0, err
		}
		r.Status = StatusExpired
		if _, err := tx.Exec(ctx, `UPDATE inventory_reservations SET status = 'expired' WHERE id = $1`, r.ID); err != nil {
			return 0, err
		}
		if err := insertOutbox(ctx, tx, "stock.expired", r.ID, r); err != nil {
			return 0, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return len(expiredList), nil
}

func lockReservation(ctx context.Context, tx pgx.Tx, id string) (Reservation, error) {
	var r Reservation
	var exp *time.Time
	err := tx.QueryRow(ctx, `
		SELECT id, idempotency_key, order_id, sku, quantity, status, created_at, expires_at
		FROM inventory_reservations
		WHERE id = $1
		FOR UPDATE`, id).Scan(
		&r.ID, &r.IdempotencyKey, &r.OrderID, &r.SKU,
		&r.Quantity, &r.Status, &r.CreatedAt, &exp)
	if errors.Is(err, pgx.ErrNoRows) {
		return Reservation{}, ErrReservationNotFound
	}
	if err != nil {
		return Reservation{}, err
	}
	if exp != nil {
		r.ExpiresAt = *exp
	}
	return r, nil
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
