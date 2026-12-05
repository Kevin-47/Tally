// Author: kevingeorge
package order

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"
)

// MemStore is an in-memory Store for unit tests.
type MemStore struct {
	mu     sync.RWMutex
	orders map[string]Order
	byKey  map[string]string
	steps  map[string][]SagaStep
}

// NewMemStore creates an empty in-memory order Store.
func NewMemStore() *MemStore {
	return &MemStore{
		orders: make(map[string]Order),
		byKey:  make(map[string]string),
		steps:  make(map[string][]SagaStep),
	}
}

func (m *MemStore) CreateOrder(_ context.Context, o Order) (Order, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if existingID, ok := m.byKey[o.IdempotencyKey]; ok {
		cur := m.orders[existingID]
		if cur.CustomerAccountID != o.CustomerAccountID || cur.MerchantAccountID != o.MerchantAccountID ||
			cur.SKU != o.SKU || cur.Quantity != o.Quantity || cur.Amount != o.Amount {
			return Order{}, false, ErrIdempotencyConflict
		}
		return cur, true, nil
	}
	if o.ID == "" {
		o.ID = newID()
	}
	now := time.Now().UTC()
	if o.CreatedAt.IsZero() {
		o.CreatedAt = now
	}
	o.UpdatedAt = now
	m.orders[o.ID] = o
	m.byKey[o.IdempotencyKey] = o.ID
	return o, false, nil
}

func (m *MemStore) GetOrder(_ context.Context, id string) (Order, bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	o, ok := m.orders[id]
	return o, ok, nil
}

func (m *MemStore) UpdateOrder(_ context.Context, o Order, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.orders[o.ID]; !ok {
		return ErrOrderNotFound
	}
	o.UpdatedAt = time.Now().UTC()
	m.orders[o.ID] = o
	return nil
}

func (m *MemStore) ListInFlight(_ context.Context, limit int) ([]Order, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Order
	for _, o := range m.orders {
		if !o.Status.IsTerminal() {
			out = append(out, o)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (m *MemStore) RecordStep(_ context.Context, orderID, step string, status Status, detail string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.steps[orderID] = append(m.steps[orderID], SagaStep{
		ID:        newID(),
		OrderID:   orderID,
		Step:      step,
		Status:    status,
		Detail:    detail,
		CreatedAt: time.Now().UTC(),
	})
	return nil
}

func (m *MemStore) GetSteps(_ context.Context, orderID string) ([]SagaStep, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.steps[orderID]
	out := make([]SagaStep, len(s))
	copy(out, s)
	return out, nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
