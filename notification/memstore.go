// Author: kevingeorge
package notification

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"sync"
	"time"
)

type MemStore struct {
	mu      sync.RWMutex
	records []Record
	byEvent map[string]Record
}

func NewMemStore() *MemStore {
	return &MemStore{byEvent: make(map[string]Record)}
}

func (m *MemStore) Save(_ context.Context, r Record) (Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.byEvent[r.EventID]; ok {
		return cur, nil
	}
	if r.ID == "" {
		r.ID = newID()
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = time.Now().UTC()
	}
	m.byEvent[r.EventID] = r
	m.records = append(m.records, r)
	return r, nil
}

func (m *MemStore) List(_ context.Context, limit int) ([]Record, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if limit <= 0 || limit > len(m.records) {
		limit = len(m.records)
	}
	out := make([]Record, 0, limit)
	for i := len(m.records) - 1; i >= len(m.records)-limit; i-- {
		out = append(out, m.records[i])
	}
	return out, nil
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
