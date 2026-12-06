// Author: kevingeorge
package fraud

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Engine evaluates ledger transactions against a configurable set of fraud
// rules and a sliding-window velocity tracker. It is safe for concurrent use.
type Engine struct {
	cfg     Config
	tracker *HistoryTracker
	now     func() time.Time

	mu        sync.RWMutex
	blocklist map[string]bool
	allowlist map[string]bool
	rules     []Rule
	mlClient  *MLSidecarClient

	totalEval atomic.Int64
	allowed   atomic.Int64
	reviewed  atomic.Int64
	blocked   atomic.Int64
}

// NewEngine constructs a fraud Engine from cfg.
func NewEngine(cfg Config) *Engine {
	bl := make(map[string]bool, len(cfg.Blocklist))
	for _, id := range cfg.Blocklist {
		if id != "" {
			bl[id] = true
		}
	}
	al := make(map[string]bool, len(cfg.Allowlist))
	for _, id := range cfg.Allowlist {
		if id != "" {
			al[id] = true
		}
	}
	e := &Engine{
		cfg:       cfg,
		tracker:   NewHistoryTracker(cfg.VelocityWindow),
		now:       time.Now,
		blocklist: bl,
		allowlist: al,
	}
	e.rules = buildRules(cfg, e.tracker, &e.blocklist, &e.mu)
	return e
}

// SetClock overrides the engine clock (intended for deterministic tests).
func (e *Engine) SetClock(now func() time.Time) {
	if now != nil {
		e.now = now
	}
}

// SetMLSidecar attaches an optional ML sidecar client (with circuit-breaker fallback).
func (e *Engine) SetMLSidecar(ml *MLSidecarClient) {
	e.mu.Lock()
	e.mlClient = ml
	e.mu.Unlock()
}

// Evaluate scores tx and returns an explainable Assessment. It does not mutate
// history; call Record after a transaction is accepted/applied so blocked
// attempts do not pollute legitimate velocity averages (or call Record explicitly
// when desired).
func (e *Engine) Evaluate(_ context.Context, tx TransactionContext) (Assessment, error) {
	ts := tx.Timestamp
	if ts.IsZero() {
		ts = e.now()
		tx.Timestamp = ts
	}

	if !e.cfg.Enabled {
		e.totalEval.Add(1)
		e.allowed.Add(1)
		return Assessment{
			Score:       0,
			Decision:    DecisionAllow,
			DryRun:      e.cfg.DryRun,
			EvaluatedAt: ts,
		}, nil
	}

	e.mu.RLock()
	allowlisted := e.allowlist[tx.FromAccountID]
	e.mu.RUnlock()
	if allowlisted {
		e.totalEval.Add(1)
		e.allowed.Add(1)
		return Assessment{
			Score:       0,
			Decision:    DecisionAllow,
			Signals:     []Signal{{RuleID: "allowlist", Description: "source account is allowlisted", Score: 0}},
			DryRun:      e.cfg.DryRun,
			EvaluatedAt: ts,
		}, nil
	}

	stats := e.tracker.Snapshot(tx, ts)

	var totalScore int
	var signals []Signal
	for _, rule := range e.rules {
		if sig, ok := rule.Evaluate(tx, stats); ok {
			totalScore += sig.Score
			signals = append(signals, sig)
		}
	}
	e.mu.RLock()
	ml := e.mlClient
	e.mu.RUnlock()
	if ml != nil {
		if sig, ok := ml.Score(context.Background(), tx); ok {
			totalScore += sig.Score
			signals = append(signals, sig)
		}
	}
	if totalScore > 100 {
		totalScore = 100
	}

	decision := DecisionAllow
	switch {
	case totalScore >= e.cfg.BlockThreshold:
		decision = DecisionBlock
		e.blocked.Add(1)
	case totalScore >= e.cfg.ReviewThreshold:
		decision = DecisionReview
		e.reviewed.Add(1)
	default:
		e.allowed.Add(1)
	}
	e.totalEval.Add(1)

	return Assessment{
		Score:       totalScore,
		Decision:    decision,
		Signals:     signals,
		DryRun:      e.cfg.DryRun,
		EvaluatedAt: ts,
	}, nil
}

// Record records an accepted transaction in the sliding-window history tracker.
func (e *Engine) Record(tx TransactionContext) {
	ts := tx.Timestamp
	if ts.IsZero() {
		ts = e.now()
	}
	e.tracker.Record(tx, ts)
}

// AddToBlocklist adds an account ID to the runtime blocklist.
func (e *Engine) AddToBlocklist(accountID string) {
	if accountID == "" {
		return
	}
	e.mu.Lock()
	e.blocklist[accountID] = true
	e.mu.Unlock()
}

// RemoveFromBlocklist removes an account ID from the runtime blocklist.
func (e *Engine) RemoveFromBlocklist(accountID string) {
	e.mu.Lock()
	delete(e.blocklist, accountID)
	e.mu.Unlock()
}

// IsBlocklisted reports whether accountID is currently blocklisted.
func (e *Engine) IsBlocklisted(accountID string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.blocklist[accountID]
}

// Stats returns a snapshot of engine evaluation counters and list sizes.
func (e *Engine) Stats() EngineStats {
	e.mu.RLock()
	blSize := len(e.blocklist)
	alSize := len(e.allowlist)
	e.mu.RUnlock()
	return EngineStats{
		TotalEvaluations: e.totalEval.Load(),
		Allowed:          e.allowed.Load(),
		Reviewed:         e.reviewed.Load(),
		Blocked:          e.blocked.Load(),
		BlocklistSize:    blSize,
		AllowlistSize:    alSize,
	}
}
