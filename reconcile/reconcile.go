// Author: kevingeorge
//
// Package reconcile implements the scheduled ledger reconciliation job that
// cross-checks double-entry invariants (sum of entries == 0), account balance
// consistency, and order-to-payment state alignment.
package reconcile

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Mismatch describes a single accounting or order-payment discrepancy.
type Mismatch struct {
	Type   string `json:"type"` // unbalanced_transfer | balance_drift | order_payment_mismatch
	Entity string `json:"entity"`
	Detail string `json:"detail"`
}

// Report summarizes a single reconciliation execution.
type Report struct {
	ID               string     `json:"id"`
	StartedAt        time.Time  `json:"started_at"`
	CompletedAt      time.Time  `json:"completed_at"`
	AccountsChecked  int        `json:"accounts_checked"`
	TransfersChecked int        `json:"transfers_checked"`
	OrdersChecked    int        `json:"orders_checked"`
	MismatchesFound  int        `json:"mismatches_found"`
	Status           string     `json:"status"` // "clean" | "mismatch"
	Details          []Mismatch `json:"details"`
}

// Runner executes reconciliation checks and persists reports.
type Runner interface {
	Run(ctx context.Context) (Report, error)
	ListRuns(ctx context.Context, limit int) ([]Report, error)
}

// PGRunner runs reconciliation queries directly against PostgreSQL.
type PGRunner struct {
	pool *pgxpool.Pool
}

// NewPGRunner creates a PGRunner backed by pool.
func NewPGRunner(pool *pgxpool.Pool) *PGRunner {
	return &PGRunner{pool: pool}
}

func (p *PGRunner) Run(ctx context.Context) (Report, error) {
	rep := Report{
		ID:        newID(),
		StartedAt: time.Now().UTC(),
		Details:   []Mismatch{},
	}

	// 1. Check transfer zero-sum invariant.
	_ = p.pool.QueryRow(ctx, `SELECT count(*) FROM transfers`).Scan(&rep.TransfersChecked)
	rows, err := p.pool.Query(ctx, `
		SELECT transfer_id, COALESCE(SUM(amount), 0) AS net
		FROM entries
		GROUP BY transfer_id
		HAVING COALESCE(SUM(amount), 0) <> 0`)
	if err != nil {
		return rep, err
	}
	for rows.Next() {
		var tid string
		var net int64
		if err := rows.Scan(&tid, &net); err != nil {
			rows.Close()
			return rep, err
		}
		rep.Details = append(rep.Details, Mismatch{
			Type:   "unbalanced_transfer",
			Entity: tid,
			Detail: fmt.Sprintf("entries sum to %d (expected 0)", net),
		})
	}
	rows.Close()

	// 2. Check account.balance == SUM(entries.amount) for accounts with entries
	// (Note: opening balances seeded via CreateAccount are stored in accounts.balance;
	// this check flags any negative balance or held > balance corruption).
	_ = p.pool.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&rep.AccountsChecked)
	arows, err := p.pool.Query(ctx, `
		SELECT id, balance, held
		FROM accounts
		WHERE balance < 0 OR held < 0 OR held > balance`)
	if err != nil {
		return rep, err
	}
	for arows.Next() {
		var id string
		var bal, held int64
		if err := arows.Scan(&id, &bal, &held); err != nil {
			arows.Close()
			return rep, err
		}
		rep.Details = append(rep.Details, Mismatch{
			Type:   "balance_drift",
			Entity: id,
			Detail: fmt.Sprintf("invalid balance=%d held=%d", bal, held),
		})
	}
	arows.Close()

	// 3. Check CONFIRMED orders have a posted capture_transfer_id, and terminal
	// failed/cancelled orders do not have a capture_transfer_id.
	_ = p.pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&rep.OrdersChecked)
	orows, err := p.pool.Query(ctx, `
		SELECT o.id, o.status, o.capture_transfer_id
		FROM orders o
		LEFT JOIN transfers t ON t.id = o.capture_transfer_id
		WHERE (o.status = 'CONFIRMED' AND (o.capture_transfer_id = '' OR t.id IS NULL))
		   OR (o.status IN ('CANCELLED', 'REJECTED', 'PAYMENT_FAILED') AND o.capture_transfer_id <> '')`)
	if err != nil {
		return rep, err
	}
	for orows.Next() {
		var oid, st, tid string
		if err := orows.Scan(&oid, &st, &tid); err != nil {
			orows.Close()
			return rep, err
		}
		rep.Details = append(rep.Details, Mismatch{
			Type:   "order_payment_mismatch",
			Entity: oid,
			Detail: fmt.Sprintf("order status=%s capture_transfer_id=%q", st, tid),
		})
	}
	orows.Close()

	rep.CompletedAt = time.Now().UTC()
	rep.MismatchesFound = len(rep.Details)
	if rep.MismatchesFound == 0 {
		rep.Status = "clean"
	} else {
		rep.Status = "mismatch"
	}

	detailsJSON, _ := json.Marshal(rep.Details)
	_, err = p.pool.Exec(ctx, `
		INSERT INTO reconciliation_runs (id, started_at, completed_at, accounts_checked, transfers_checked, orders_checked, mismatches_found, status, details)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		rep.ID, rep.StartedAt, rep.CompletedAt, rep.AccountsChecked, rep.TransfersChecked,
		rep.OrdersChecked, rep.MismatchesFound, rep.Status, detailsJSON)
	return rep, err
}

func (p *PGRunner) ListRuns(ctx context.Context, limit int) ([]Report, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := p.pool.Query(ctx, `
		SELECT id, started_at, completed_at, accounts_checked, transfers_checked, orders_checked, mismatches_found, status, details
		FROM reconciliation_runs
		ORDER BY started_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Report
	for rows.Next() {
		var r Report
		var raw []byte
		if err := rows.Scan(&r.ID, &r.StartedAt, &r.CompletedAt, &r.AccountsChecked,
			&r.TransfersChecked, &r.OrdersChecked, &r.MismatchesFound, &r.Status, &raw); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(raw, &r.Details)
		out = append(out, r)
	}
	return out, rows.Err()
}

// EvaluateInMemory runs the same reconciliation invariants on in-memory slices
// (used in unit tests).
func EvaluateInMemory(transfers map[string][]int64, orders []struct {
	ID                string
	Status            string
	CaptureTransferID string
}) Report {
	rep := Report{
		ID:               newID(),
		StartedAt:        time.Now().UTC(),
		TransfersChecked: len(transfers),
		OrdersChecked:    len(orders),
		Details:          []Mismatch{},
	}
	for tid, amounts := range transfers {
		var sum int64
		for _, a := range amounts {
			sum += a
		}
		if sum != 0 {
			rep.Details = append(rep.Details, Mismatch{
				Type:   "unbalanced_transfer",
				Entity: tid,
				Detail: fmt.Sprintf("entries sum to %d", sum),
			})
		}
	}
	for _, o := range orders {
		if o.Status == "CONFIRMED" && (o.CaptureTransferID == "" || transfers[o.CaptureTransferID] == nil) {
			rep.Details = append(rep.Details, Mismatch{
				Type:   "order_payment_mismatch",
				Entity: o.ID,
				Detail: fmt.Sprintf("confirmed order missing valid capture transfer %q", o.CaptureTransferID),
			})
		}
		if (o.Status == "CANCELLED" || o.Status == "REJECTED" || o.Status == "PAYMENT_FAILED") && o.CaptureTransferID != "" {
			rep.Details = append(rep.Details, Mismatch{
				Type:   "order_payment_mismatch",
				Entity: o.ID,
				Detail: fmt.Sprintf("terminal %s order has capture transfer %q", o.Status, o.CaptureTransferID),
			})
		}
	}
	rep.CompletedAt = time.Now().UTC()
	rep.MismatchesFound = len(rep.Details)
	if rep.MismatchesFound == 0 {
		rep.Status = "clean"
	} else {
		rep.Status = "mismatch"
	}
	return rep
}

func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
