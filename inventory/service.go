// Author: kevingeorge
package inventory

import (
	"context"
	"time"
)

// Service enforces inventory validation rules and delegates atomic stock
// reservation, commit, release, and TTL expiry to a Store.
type Service struct {
	store Store
	now   func() time.Time
}

// New returns an inventory Service backed by store.
func New(store Store) *Service {
	return &Service{store: store, now: time.Now}
}

// SetClock overrides the service clock (for deterministic TTL expiry tests).
func (s *Service) SetClock(now func() time.Time) {
	if now != nil {
		s.now = now
	}
}

func (s *Service) CreateItem(ctx context.Context, sku, name string, total int64) error {
	if sku == "" {
		return ErrMissingSKU
	}
	if total < 0 {
		return ErrInvalidQuantity
	}
	return s.store.CreateItem(ctx, Item{SKU: sku, Name: name, Total: total})
}

func (s *Service) GetItem(ctx context.Context, sku string) (Item, error) {
	if sku == "" {
		return Item{}, ErrMissingSKU
	}
	return s.store.GetItem(ctx, sku)
}

func (s *Service) Reserve(ctx context.Context, req ReserveRequest) (Reservation, error) {
	if req.IdempotencyKey == "" {
		return Reservation{}, ErrMissingIdempotencyKey
	}
	if req.SKU == "" {
		return Reservation{}, ErrMissingSKU
	}
	if req.Quantity <= 0 {
		return Reservation{}, ErrInvalidQuantity
	}
	return s.store.Reserve(ctx, req, s.now())
}

func (s *Service) Commit(ctx context.Context, reservationID string) (Reservation, error) {
	return s.store.Commit(ctx, reservationID)
}

func (s *Service) Release(ctx context.Context, reservationID string) (Reservation, error) {
	return s.store.Release(ctx, reservationID)
}

func (s *Service) GetReservation(ctx context.Context, id string) (Reservation, bool, error) {
	return s.store.GetReservation(ctx, id)
}

func (s *Service) ExpireReservations(ctx context.Context) (int, error) {
	return s.store.ExpireReservations(ctx, s.now())
}
