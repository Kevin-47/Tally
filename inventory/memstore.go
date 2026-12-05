// Author: kevingeorge
package inventory

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"
)

// MemStore is a thread-safe in-memory Store for unit tests and dev mode.
type MemStore struct {
	mu           sync.Mutex
	items        map[string]Item
	reservations map[string]Reservation
	byKey        map[string]string
}

// NewMemStore creates an empty in-memory inventory Store.
func NewMemStore() *MemStore {
	return &MemStore{
		items:        make(map[string]Item),
		reservations: make(map[string]Reservation),
		byKey:        make(map[string]string),
	}
}

func (m *MemStore) CreateItem(_ context.Context, item Item) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.items[item.SKU]; ok {
		if cur.Total == item.Total && cur.Name == item.Name && cur.Reserved == 0 {
			return nil
		}
		return ErrItemExists
	}
	if item.UpdatedAt.IsZero() {
		item.UpdatedAt = time.Now().UTC()
	}
	item.Version = 1
	m.items[item.SKU] = item
	return nil
}

func (m *MemStore) GetItem(_ context.Context, sku string) (Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	it, ok := m.items[sku]
	if !ok {
		return Item{}, ErrItemNotFound
	}
	return it, nil
}

func (m *MemStore) Reserve(_ context.Context, req ReserveRequest, now time.Time) (Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if existingID, ok := m.byKey[req.IdempotencyKey]; ok {
		r := m.reservations[existingID]
		if r.SKU != req.SKU || r.Quantity != req.Quantity || r.OrderID != req.OrderID {
			return Reservation{}, ErrIdempotencyConflict
		}
		return r, nil
	}

	it, ok := m.items[req.SKU]
	if !ok {
		return Reservation{}, ErrItemNotFound
	}
	if it.Available() < req.Quantity {
		return Reservation{}, ErrInsufficientStock
	}

	it.Reserved += req.Quantity
	it.Version++
	it.UpdatedAt = now
	m.items[req.SKU] = it

	r := Reservation{
		ID:             newID(),
		IdempotencyKey: req.IdempotencyKey,
		OrderID:        req.OrderID,
		SKU:            req.SKU,
		Quantity:       req.Quantity,
		Status:         StatusReserved,
		CreatedAt:      now,
	}
	if req.TTL > 0 {
		r.ExpiresAt = now.Add(req.TTL)
	}
	m.reservations[r.ID] = r
	m.byKey[req.IdempotencyKey] = r.ID
	return r, nil
}

func (m *MemStore) Commit(_ context.Context, reservationID string) (Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	r, ok := m.reservations[reservationID]
	if !ok {
		return Reservation{}, ErrReservationNotFound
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

	it := m.items[r.SKU]
	it.Reserved -= r.Quantity
	it.Total -= r.Quantity
	it.Version++
	it.UpdatedAt = time.Now().UTC()
	m.items[r.SKU] = it

	r.Status = StatusCommitted
	m.reservations[r.ID] = r
	return r, nil
}

func (m *MemStore) Release(_ context.Context, reservationID string) (Reservation, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	r, ok := m.reservations[reservationID]
	if !ok {
		return Reservation{}, ErrReservationNotFound
	}
	if r.Status == StatusReleased || r.Status == StatusExpired {
		return r, nil
	}
	if r.Status != StatusReserved {
		return Reservation{}, ErrReservationNotActive
	}

	it := m.items[r.SKU]
	it.Reserved -= r.Quantity
	it.Version++
	it.UpdatedAt = time.Now().UTC()
	m.items[r.SKU] = it

	r.Status = StatusReleased
	m.reservations[r.ID] = r
	return r, nil
}

func (m *MemStore) GetReservation(_ context.Context, id string) (Reservation, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.reservations[id]
	return r, ok, nil
}

func (m *MemStore) ExpireReservations(_ context.Context, now time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	expired := 0
	for id, r := range m.reservations {
		if r.Status != StatusReserved || r.ExpiresAt.IsZero() || r.ExpiresAt.After(now) {
			continue
		}
		it := m.items[r.SKU]
		it.Reserved -= r.Quantity
		it.Version++
		it.UpdatedAt = now
		m.items[r.SKU] = it

		r.Status = StatusExpired
		m.reservations[id] = r
		expired++
	}
	return expired, nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
