package fraud

import (
	"sync"
	"time"
)

// windowEvent records a single historical transaction for velocity/fan-out tracking.
type windowEvent struct {
	idempotencyKey string
	toAccountID    string
	amount         int64
	timestamp      time.Time
}

// AccountStats is a point-in-time snapshot of an account's recent and lifetime
// activity used by fraud rules.
type AccountStats struct {
	WindowCount       int
	WindowVolume      int64
	DistinctDests     int
	DestSeenInWindow  bool
	StructuringCount  int
	LifetimeCount     int
	LifetimeAvgAmount float64
}

type accountHistory struct {
	events      []windowEvent
	seenKeys    map[string]struct{}
	lifetimeSum int64
	lifetimeCnt int
}

// HistoryTracker maintains per-account sliding-window velocity and lifetime
// average statistics in memory, deduplicating on IdempotencyKey so retries
// never inflate velocity scores.
type HistoryTracker struct {
	mu     sync.Mutex
	window time.Duration
	byAcct map[string]*accountHistory
}

// NewHistoryTracker creates a tracker with the given sliding window duration.
func NewHistoryTracker(window time.Duration) *HistoryTracker {
	if window <= 0 {
		window = 5 * time.Minute
	}
	return &HistoryTracker{
		window: window,
		byAcct: make(map[string]*accountHistory),
	}
}

// Snapshot returns the current sliding-window and lifetime stats for
// tx.FromAccountID at now, pruning expired events.
func (h *HistoryTracker) Snapshot(tx TransactionContext, now time.Time) AccountStats {
	h.mu.Lock()
	defer h.mu.Unlock()

	ah, ok := h.byAcct[tx.FromAccountID]
	if !ok {
		return AccountStats{}
	}

	cutoff := now.Add(-h.window)
	pruned := ah.events[:0]
	dests := make(map[string]struct{})
	var stats AccountStats

	for _, ev := range ah.events {
		if ev.timestamp.Before(cutoff) {
			if ev.idempotencyKey != "" {
				delete(ah.seenKeys, ev.idempotencyKey)
			}
			continue
		}
		pruned = append(pruned, ev)
		stats.WindowCount++
		stats.WindowVolume += ev.amount
		if ev.toAccountID != "" {
			dests[ev.toAccountID] = struct{}{}
			if ev.toAccountID == tx.ToAccountID {
				stats.DestSeenInWindow = true
			}
		}
	}
	ah.events = pruned
	stats.DistinctDests = len(dests)
	stats.LifetimeCount = ah.lifetimeCnt
	if ah.lifetimeCnt > 0 {
		stats.LifetimeAvgAmount = float64(ah.lifetimeSum) / float64(ah.lifetimeCnt)
	}
	return stats
}

// CountStructuring returns how many events in the active window fall into
// [low, high). Must be called with Snapshot or independently.
func (h *HistoryTracker) CountStructuring(accountID string, low, high int64, now time.Time) int {
	h.mu.Lock()
	defer h.mu.Unlock()

	ah, ok := h.byAcct[accountID]
	if !ok {
		return 0
	}
	cutoff := now.Add(-h.window)
	count := 0
	for _, ev := range ah.events {
		if ev.timestamp.Before(cutoff) {
			continue
		}
		if ev.amount >= low && ev.amount < high {
			count++
		}
	}
	return count
}

// Record adds a transaction to the account's history. Duplicate IdempotencyKeys
// are ignored so idempotent retries do not double-count.
func (h *HistoryTracker) Record(tx TransactionContext, now time.Time) {
	if tx.FromAccountID == "" || tx.Amount <= 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()

	ah, ok := h.byAcct[tx.FromAccountID]
	if !ok {
		ah = &accountHistory{
			seenKeys: make(map[string]struct{}),
		}
		h.byAcct[tx.FromAccountID] = ah
	}

	if tx.IdempotencyKey != "" {
		if _, dup := ah.seenKeys[tx.IdempotencyKey]; dup {
			return
		}
		ah.seenKeys[tx.IdempotencyKey] = struct{}{}
	}

	ah.events = append(ah.events, windowEvent{
		idempotencyKey: tx.IdempotencyKey,
		toAccountID:    tx.ToAccountID,
		amount:         tx.Amount,
		timestamp:      now,
	})
	ah.lifetimeSum += tx.Amount
	ah.lifetimeCnt++
}
