// Package fraud implements a real-time, explainable payment fraud detection
// engine for the ledger. It combines rule-based risk scoring, sliding-window
// velocity and structuring detection, balance-drain heuristics, and contextual
// payment metadata signals.
package fraud

import "time"

// Decision is the action recommended by the fraud engine for a transaction.
type Decision string

const (
	DecisionAllow  Decision = "allow"
	DecisionReview Decision = "review"
	DecisionBlock  Decision = "block"
)

// OperationType identifies the ledger operation being evaluated.
type OperationType string

const (
	OpTransfer  OperationType = "transfer"
	OpAuthorize OperationType = "authorize"
	OpPosting   OperationType = "posting"
)

// TransactionContext carries all ledger state and payment metadata needed to
// score a transaction before funds move.
type TransactionContext struct {
	IdempotencyKey string
	Operation      OperationType
	FromAccountID  string
	ToAccountID    string
	Amount         int64 // minor units (e.g. cents)
	Currency       string

	// Ledger account state prior to the transaction.
	FromBalance       int64
	FromAvailable     int64
	ToBalance         int64
	ToBalanceKnown    bool
	FromHistoryCount  int
	HistoryCountKnown bool

	// Payment & contextual metadata (optional).
	PaymentMethod  string
	Category       string
	Country        string
	AccountCountry string
	DeviceID       string
	IPAddress      string
	Timestamp      time.Time
}

// Signal is a single explainable risk indicator triggered during evaluation.
type Signal struct {
	RuleID      string `json:"rule_id"`
	Description string `json:"description"`
	Score       int    `json:"score"`
}

// Assessment is the complete result of evaluating a transaction.
type Assessment struct {
	Score       int       `json:"score"`
	Decision    Decision  `json:"decision"`
	Signals     []Signal  `json:"signals,omitempty"`
	DryRun      bool      `json:"dry_run,omitempty"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

// Config configures thresholds, sliding windows, and watchlists for Engine.
type Config struct {
	Enabled         bool
	DryRun          bool
	ReviewThreshold int
	BlockThreshold  int

	HighAmountThreshold     int64
	CriticalAmountThreshold int64

	DrainRatioThreshold float64
	DrainMinAmount      int64

	VelocityWindow    time.Duration
	VelocityMaxCount  int
	VelocityMaxVolume int64
	FanOutMaxDistinct int

	AnomalyMultiplier float64
	AnomalyMinSamples int

	NewAccountMaxEntries int
	NewAccountHighAmount int64

	StructuringRatio    float64
	StructuringMinCount int

	Blocklist          []string
	Allowlist          []string
	HighRiskCategories []string
	HighRiskMethods    []string
}

// DefaultConfig returns production-sensible defaults for minor-unit (cent)
// ledgers.
func DefaultConfig() Config {
	return Config{
		Enabled:                 true,
		DryRun:                  false,
		ReviewThreshold:         50,
		BlockThreshold:          75,
		HighAmountThreshold:     100_000, // $1,000.00
		CriticalAmountThreshold: 500_000, // $5,000.00
		DrainRatioThreshold:     0.90,
		DrainMinAmount:          10_000, // $100.00
		VelocityWindow:          5 * time.Minute,
		VelocityMaxCount:        5,
		VelocityMaxVolume:       250_000, // $2,500.00
		FanOutMaxDistinct:       3,
		AnomalyMultiplier:       5.0,
		AnomalyMinSamples:       3,
		NewAccountMaxEntries:    2,
		NewAccountHighAmount:    50_000, // $500.00
		StructuringRatio:        0.80,
		StructuringMinCount:     2,
		HighRiskCategories: []string{
			"gift_cards", "crypto", "gambling", "wire", "precious_metals",
		},
		HighRiskMethods: []string{
			"crypto", "prepaid_card", "anonymous_wallet",
		},
	}
}

// EngineStats summarizes runtime activity of the fraud engine.
type EngineStats struct {
	TotalEvaluations int64 `json:"total_evaluations"`
	Allowed          int64 `json:"allowed"`
	Reviewed         int64 `json:"reviewed"`
	Blocked          int64 `json:"blocked"`
	BlocklistSize    int   `json:"blocklist_size"`
	AllowlistSize    int   `json:"allowlist_size"`
}
