package fraud

import (
	"fmt"
	"strings"
	"time"
)

// Rule evaluates a single fraud heuristic against a transaction and its
// account history, returning a Signal and true if triggered.
type Rule interface {
	Evaluate(tx TransactionContext, stats AccountStats) (Signal, bool)
}

type ruleFunc func(tx TransactionContext, stats AccountStats) (Signal, bool)

func (f ruleFunc) Evaluate(tx TransactionContext, stats AccountStats) (Signal, bool) {
	return f(tx, stats)
}

func buildRules(cfg Config, tracker *HistoryTracker, blocklist *map[string]bool, mu interface {
	RLock()
	RUnlock()
}) []Rule {
	highCats := toLowerSet(cfg.HighRiskCategories)
	highMethods := toLowerSet(cfg.HighRiskMethods)

	return []Rule{
		// 1. Watchlist / blocklist: immediate block.
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			mu.RLock()
			fromBlocked := (*blocklist)[tx.FromAccountID]
			toBlocked := tx.ToAccountID != "" && (*blocklist)[tx.ToAccountID]
			mu.RUnlock()
			if fromBlocked {
				return Signal{
					RuleID:      "blocklist_source",
					Description: fmt.Sprintf("source account %q is blocklisted", tx.FromAccountID),
					Score:       100,
				}, true
			}
			if toBlocked {
				return Signal{
					RuleID:      "blocklist_destination",
					Description: fmt.Sprintf("destination account %q is blocklisted", tx.ToAccountID),
					Score:       100,
				}, true
			}
			return Signal{}, false
		}),

		// 2. High / critical single-transaction amount.
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if cfg.CriticalAmountThreshold > 0 && tx.Amount >= cfg.CriticalAmountThreshold {
				return Signal{
					RuleID:      "critical_amount",
					Description: fmt.Sprintf("amount %d exceeds critical threshold %d", tx.Amount, cfg.CriticalAmountThreshold),
					Score:       45,
				}, true
			}
			if cfg.HighAmountThreshold > 0 && tx.Amount >= cfg.HighAmountThreshold {
				return Signal{
					RuleID:      "high_amount",
					Description: fmt.Sprintf("amount %d exceeds high-value threshold %d", tx.Amount, cfg.HighAmountThreshold),
					Score:       25,
				}, true
			}
			return Signal{}, false
		}),

		// 3. Account drain (from PaySim oldbalanceOrg/newbalanceOrig & mule dest).
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if tx.FromAvailable <= 0 || tx.Amount < cfg.DrainMinAmount {
				return Signal{}, false
			}
			ratio := float64(tx.Amount) / float64(tx.FromAvailable)
			if ratio < cfg.DrainRatioThreshold {
				return Signal{}, false
			}
			score := 35
			desc := fmt.Sprintf("draining %.0f%% of available balance (%d of %d)", ratio*100, tx.Amount, tx.FromAvailable)
			if tx.ToBalanceKnown && tx.ToBalance == 0 {
				score += 15
				desc += " into zero-balance destination account"
			}
			return Signal{
				RuleID:      "account_drain",
				Description: desc,
				Score:       score,
			}, true
		}),

		// 4. Velocity count & cumulative volume in sliding window.
		ruleFunc(func(tx TransactionContext, stats AccountStats) (Signal, bool) {
			if cfg.VelocityMaxCount > 0 && stats.WindowCount >= cfg.VelocityMaxCount {
				return Signal{
					RuleID:      "velocity_count",
					Description: fmt.Sprintf("%d transactions in %s window (limit %d)", stats.WindowCount+1, cfg.VelocityWindow, cfg.VelocityMaxCount),
					Score:       35,
				}, true
			}
			if cfg.VelocityMaxVolume > 0 && stats.WindowVolume+tx.Amount > cfg.VelocityMaxVolume {
				return Signal{
					RuleID:      "velocity_volume",
					Description: fmt.Sprintf("window volume %d exceeds limit %d", stats.WindowVolume+tx.Amount, cfg.VelocityMaxVolume),
					Score:       30,
				}, true
			}
			return Signal{}, false
		}),

		// 5. Fan-out: one source sending to many distinct destinations rapidly.
		ruleFunc(func(tx TransactionContext, stats AccountStats) (Signal, bool) {
			if cfg.FanOutMaxDistinct <= 0 || tx.ToAccountID == "" {
				return Signal{}, false
			}
			if !stats.DestSeenInWindow && stats.DistinctDests >= cfg.FanOutMaxDistinct {
				return Signal{
					RuleID:      "fan_out",
					Description: fmt.Sprintf("transferring to %d+ distinct destinations within %s", stats.DistinctDests+1, cfg.VelocityWindow),
					Score:       25,
				}, true
			}
			return Signal{}, false
		}),

		// 6. Structuring / smurfing: repeated transactions just below high-value limit.
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if cfg.HighAmountThreshold <= 0 || cfg.StructuringRatio <= 0 || cfg.StructuringMinCount <= 0 {
				return Signal{}, false
			}
			low := int64(float64(cfg.HighAmountThreshold) * cfg.StructuringRatio)
			if tx.Amount < low || tx.Amount >= cfg.HighAmountThreshold {
				return Signal{}, false
			}
			now := tx.Timestamp
			if now.IsZero() {
				now = time.Now()
			}
			prior := tracker.CountStructuring(tx.FromAccountID, low, cfg.HighAmountThreshold, now)
			if prior >= cfg.StructuringMinCount {
				return Signal{
					RuleID:      "structuring",
					Description: fmt.Sprintf("%d near-threshold transactions in %s window (possible structuring)", prior+1, cfg.VelocityWindow),
					Score:       30,
				}, true
			}
			return Signal{}, false
		}),

		// 7. Historical amount anomaly (amount >> account's average).
		ruleFunc(func(tx TransactionContext, stats AccountStats) (Signal, bool) {
			if cfg.AnomalyMinSamples <= 0 || stats.LifetimeCount < cfg.AnomalyMinSamples || stats.LifetimeAvgAmount <= 0 {
				return Signal{}, false
			}
			ratio := float64(tx.Amount) / stats.LifetimeAvgAmount
			if ratio >= cfg.AnomalyMultiplier {
				return Signal{
					RuleID:      "amount_anomaly",
					Description: fmt.Sprintf("amount %d is %.1fx account average (%.0f)", tx.Amount, ratio, stats.LifetimeAvgAmount),
					Score:       25,
				}, true
			}
			return Signal{}, false
		}),

		// 8. New account moving high value immediately.
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if !tx.HistoryCountKnown || cfg.NewAccountHighAmount <= 0 {
				return Signal{}, false
			}
			if tx.FromHistoryCount <= cfg.NewAccountMaxEntries && tx.Amount >= cfg.NewAccountHighAmount {
				return Signal{
					RuleID:      "new_account_high_value",
					Description: fmt.Sprintf("new account (%d prior entries) initiating high-value transfer %d", tx.FromHistoryCount, tx.Amount),
					Score:       25,
				}, true
			}
			return Signal{}, false
		}),

		// 9. High-risk payment method (from payment-fraud-analysis.ipynb).
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if tx.PaymentMethod == "" {
				return Signal{}, false
			}
			if highMethods[strings.ToLower(strings.TrimSpace(tx.PaymentMethod))] {
				return Signal{
					RuleID:      "high_risk_method",
					Description: fmt.Sprintf("high-risk payment method %q", tx.PaymentMethod),
					Score:       15,
				}, true
			}
			return Signal{}, false
		}),

		// 10. High-risk merchant category (from payment-fraud-analysis.ipynb).
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if tx.Category == "" {
				return Signal{}, false
			}
			if highCats[strings.ToLower(strings.TrimSpace(tx.Category))] {
				return Signal{
					RuleID:      "high_risk_category",
					Description: fmt.Sprintf("high-risk category %q", tx.Category),
					Score:       20,
				}, true
			}
			return Signal{}, false
		}),

		// 11. Geo mismatch (IP/request country != account home country).
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if tx.Country == "" || tx.AccountCountry == "" {
				return Signal{}, false
			}
			if !strings.EqualFold(strings.TrimSpace(tx.Country), strings.TrimSpace(tx.AccountCountry)) {
				return Signal{
					RuleID:      "geo_mismatch",
					Description: fmt.Sprintf("request country %q differs from account country %q", tx.Country, tx.AccountCountry),
					Score:       25,
				}, true
			}
			return Signal{}, false
		}),

		// 12. Weekend high-value activity (from payment-fraud-analysis.ipynb isWeekend).
		ruleFunc(func(tx TransactionContext, _ AccountStats) (Signal, bool) {
			if cfg.HighAmountThreshold <= 0 || tx.Timestamp.IsZero() {
				return Signal{}, false
			}
			wd := tx.Timestamp.Weekday()
			if (wd == time.Saturday || wd == time.Sunday) && tx.Amount >= cfg.HighAmountThreshold/2 {
				return Signal{
					RuleID:      "weekend_high_value",
					Description: fmt.Sprintf("high-value transaction (%d) on weekend", tx.Amount),
					Score:       10,
				}, true
			}
			return Signal{}, false
		}),
	}
}

func toLowerSet(items []string) map[string]bool {
	m := make(map[string]bool, len(items))
	for _, item := range items {
		if s := strings.ToLower(strings.TrimSpace(item)); s != "" {
			m[s] = true
		}
	}
	return m
}
