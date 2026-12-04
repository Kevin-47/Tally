package fraud

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func hasRule(a Assessment, ruleID string) bool {
	for _, s := range a.Signals {
		if s.RuleID == ruleID {
			return true
		}
	}
	return false
}

func TestEngine_NormalAllowed(t *testing.T) {
	eng := NewEngine(DefaultConfig())
	a, err := eng.Evaluate(context.Background(), TransactionContext{
		IdempotencyKey: "k1",
		Operation:      OpTransfer,
		FromAccountID:  "alice",
		ToAccountID:    "bob",
		Amount:         5000, // $50
		FromBalance:    100_000,
		FromAvailable:  100_000,
		Timestamp:      time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), // Wednesday
	})
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if a.Decision != DecisionAllow || a.Score != 0 {
		t.Fatalf("got decision=%s score=%d, want allow score=0", a.Decision, a.Score)
	}
}

func TestEngine_BlocklistAndAllowlist(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Blocklist = []string{"bad-actor"}
	cfg.Allowlist = []string{"treasury"}
	eng := NewEngine(cfg)

	a, _ := eng.Evaluate(context.Background(), TransactionContext{
		FromAccountID: "bad-actor", ToAccountID: "bob", Amount: 100,
	})
	if a.Decision != DecisionBlock || a.Score != 100 || !hasRule(a, "blocklist_source") {
		t.Fatalf("expected blocklist_source block, got %+v", a)
	}

	// Destination blocklisted dynamically.
	eng.AddToBlocklist("mule")
	a, _ = eng.Evaluate(context.Background(), TransactionContext{
		FromAccountID: "alice", ToAccountID: "mule", Amount: 100,
	})
	if a.Decision != DecisionBlock || !hasRule(a, "blocklist_destination") {
		t.Fatalf("expected blocklist_destination block, got %+v", a)
	}
	eng.RemoveFromBlocklist("mule")
	if eng.IsBlocklisted("mule") {
		t.Fatal("expected mule removed from blocklist")
	}

	// Allowlist bypasses even huge amounts.
	a, _ = eng.Evaluate(context.Background(), TransactionContext{
		FromAccountID: "treasury", ToAccountID: "bob", Amount: 10_000_000,
	})
	if a.Decision != DecisionAllow || !hasRule(a, "allowlist") {
		t.Fatalf("expected allowlist bypass, got %+v", a)
	}
}

func TestEngine_AccountDrainAndMuleDestination(t *testing.T) {
	eng := NewEngine(DefaultConfig())
	a, _ := eng.Evaluate(context.Background(), TransactionContext{
		Operation:         OpTransfer,
		FromAccountID:     "victim",
		ToAccountID:       "mule",
		Amount:            100_000, // $1000 -> also triggers high_amount (+25)
		FromBalance:       100_000,
		FromAvailable:     100_000,
		ToBalance:         0,
		ToBalanceKnown:    true,
		FromHistoryCount:  1,
		HistoryCountKnown: true,
		Timestamp:         time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC),
	})
	if a.Decision != DecisionBlock {
		t.Fatalf("expected block for full drain + mule + high_amount, got %+v", a)
	}
	if !hasRule(a, "account_drain") || !hasRule(a, "high_amount") || !hasRule(a, "new_account_high_value") {
		t.Fatalf("missing expected signals: %+v", a.Signals)
	}
}

func TestEngine_VelocityAndIdempotencyDedupe(t *testing.T) {
	cfg := DefaultConfig()
	cfg.VelocityMaxCount = 3
	cfg.VelocityWindow = 5 * time.Minute
	eng := NewEngine(cfg)

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	eng.SetClock(func() time.Time { return now })

	// Record 3 distinct transactions.
	for i := 0; i < 3; i++ {
		tx := TransactionContext{
			IdempotencyKey: fmt.Sprintf("k-%d", i),
			FromAccountID:  "alice",
			ToAccountID:    "bob",
			Amount:         1000,
			Timestamp:      now,
		}
		eng.Record(tx)
		// Retrying with the same key must NOT increment velocity count.
		eng.Record(tx)
	}

	a, _ := eng.Evaluate(context.Background(), TransactionContext{
		IdempotencyKey: "k-3",
		FromAccountID:  "alice",
		ToAccountID:    "bob",
		Amount:         1000,
		Timestamp:      now.Add(10 * time.Second),
	})
	if !hasRule(a, "velocity_count") {
		t.Fatalf("expected velocity_count signal, got %+v", a)
	}

	// Advance past window -> velocity clears.
	later := now.Add(6 * time.Minute)
	a, _ = eng.Evaluate(context.Background(), TransactionContext{
		IdempotencyKey: "k-4",
		FromAccountID:  "alice",
		ToAccountID:    "bob",
		Amount:         1000,
		Timestamp:      later,
	})
	if hasRule(a, "velocity_count") {
		t.Fatalf("expected velocity_count to expire after window, got %+v", a)
	}
}

func TestEngine_FanOutAndStructuring(t *testing.T) {
	cfg := DefaultConfig()
	cfg.FanOutMaxDistinct = 3
	cfg.HighAmountThreshold = 100_000
	cfg.StructuringRatio = 0.80
	cfg.StructuringMinCount = 2
	eng := NewEngine(cfg)

	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		eng.Record(TransactionContext{
			IdempotencyKey: fmt.Sprintf("s-%d", i),
			FromAccountID:  "smurf",
			ToAccountID:    fmt.Sprintf("dest-%d", i),
			Amount:         90_000, // just below 100_000
			Timestamp:      now,
		})
	}

	a, _ := eng.Evaluate(context.Background(), TransactionContext{
		IdempotencyKey: "s-3",
		FromAccountID:  "smurf",
		ToAccountID:    "dest-new",
		Amount:         95_000,
		Timestamp:      now.Add(time.Minute),
	})
	if !hasRule(a, "fan_out") || !hasRule(a, "structuring") {
		t.Fatalf("expected fan_out and structuring signals, got %+v", a.Signals)
	}
}

func TestEngine_AmountAnomalyAndMetadata(t *testing.T) {
	eng := NewEngine(DefaultConfig())
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC) // Saturday

	for i := 0; i < 4; i++ {
		eng.Record(TransactionContext{
			IdempotencyKey: fmt.Sprintf("hist-%d", i),
			FromAccountID:  "alice",
			ToAccountID:    "merchant",
			Amount:         2_000, // $20 avg
			Timestamp:      now.Add(-24 * time.Hour),
		})
	}

	a, _ := eng.Evaluate(context.Background(), TransactionContext{
		IdempotencyKey: "anom-1",
		FromAccountID:  "alice",
		ToAccountID:    "offshore",
		Amount:         60_000, // 30x avg + weekend >= 50_000
		PaymentMethod:  "crypto",
		Category:       "gift_cards",
		Country:        "RU",
		AccountCountry: "US",
		Timestamp:      now,
	})
	if a.Decision != DecisionBlock {
		t.Fatalf("expected block for anomaly + metadata + geo mismatch, got %+v", a)
	}
	for _, id := range []string{"amount_anomaly", "high_risk_method", "high_risk_category", "geo_mismatch", "weekend_high_value"} {
		if !hasRule(a, id) {
			t.Errorf("missing expected signal %s in %+v", id, a.Signals)
		}
	}
}

func TestEngine_ConcurrentSafety(t *testing.T) {
	eng := NewEngine(DefaultConfig())
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				tx := TransactionContext{
					IdempotencyKey: fmt.Sprintf("g%d-%d", id, i),
					FromAccountID:  fmt.Sprintf("acct-%d", id%4),
					ToAccountID:    fmt.Sprintf("dest-%d", i%5),
					Amount:         5000,
				}
				_, _ = eng.Evaluate(context.Background(), tx)
				eng.Record(tx)
			}
		}(g)
	}
	wg.Wait()
	if st := eng.Stats(); st.TotalEvaluations != 16*25 {
		t.Fatalf("TotalEvaluations = %d, want %d", st.TotalEvaluations, 16*25)
	}
}
