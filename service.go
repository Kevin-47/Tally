// Author: kevingeorge
package ledger

import (
	"context"
	"time"

	"github.com/mkmbhs/ledger/fraud"
)

// FraudChecker evaluates transactions for fraud risk before money moves and
// records accepted transactions for velocity/anomaly tracking.
type FraudChecker interface {
	Evaluate(ctx context.Context, tx fraud.TransactionContext) (fraud.Assessment, error)
	Record(tx fraud.TransactionContext)
}

// ServiceOption configures optional capabilities on Service.
type ServiceOption func(*Service)

// WithFraudChecker attaches a FraudChecker to the Service.
func WithFraudChecker(fc FraudChecker) ServiceOption {
	return func(s *Service) {
		s.fraud = fc
	}
}

// Service holds the business rules of the ledger and delegates persistence and
// atomicity to a Store. Keeping validation here and atomicity in the Store keeps
// each layer small and testable. now is the clock (injectable in tests so hold
// expiry is deterministic).
type Service struct {
	store Store
	now   func() time.Time
	fraud FraudChecker
}

// New returns a Service backed by the given Store.
func New(store Store, opts ...ServiceOption) *Service {
	s := &Service{store: store, now: time.Now}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Transfer validates the request and applies it as the two-leg special case of
// a posting: one debit and one matching credit. It is safe to retry with the
// same IdempotencyKey: the transfer is applied at most once.
func (s *Service) Transfer(ctx context.Context, req TransferRequest) (Transfer, error) {
	if req.Amount <= 0 {
		return Transfer{}, ErrInvalidAmount
	}
	if req.FromAccountID == req.ToAccountID {
		return Transfer{}, ErrSameAccount
	}
	if req.IdempotencyKey == "" {
		return Transfer{}, ErrMissingIdempotencyKey
	}
	ftx, err := s.checkFraud(ctx, fraudTxFromMeta(req.IdempotencyKey, fraud.OpTransfer, req.FromAccountID, req.ToAccountID, req.Amount, "", req.Metadata))
	if err != nil {
		return Transfer{}, err
	}
	t, err := s.store.ApplyPosting(ctx, PostRequest{
		IdempotencyKey: req.IdempotencyKey,
		Postings: []Posting{
			{AccountID: req.FromAccountID, Amount: -req.Amount},
			{AccountID: req.ToAccountID, Amount: req.Amount},
		},
	})
	if err == nil && s.fraud != nil {
		s.fraud.Record(ftx)
	}
	return t, err
}

// Post validates a multi-leg posting and applies it through the Store: at
// least two legs, every amount non-zero, no account repeated, and the signed
// amounts summing to zero — money moves, it is never created. Safe to retry
// with the same IdempotencyKey: the posting is applied at most once.
func (s *Service) Post(ctx context.Context, req PostRequest) (Transfer, error) {
	if req.IdempotencyKey == "" {
		return Transfer{}, ErrMissingIdempotencyKey
	}
	if len(req.Postings) < 2 {
		return Transfer{}, ErrTooFewPostings
	}
	seen := make(map[string]bool, len(req.Postings))
	var sum Money
	var primaryDebitID string
	var primaryDebitAmt Money
	var primaryCreditID string
	for _, p := range req.Postings {
		if p.Amount == 0 {
			return Transfer{}, ErrZeroPosting
		}
		if seen[p.AccountID] {
			return Transfer{}, ErrDuplicateAccount
		}
		seen[p.AccountID] = true
		sum += p.Amount
		if p.Amount < 0 && -p.Amount > primaryDebitAmt {
			primaryDebitID = p.AccountID
			primaryDebitAmt = -p.Amount
		}
		if p.Amount > 0 && primaryCreditID == "" {
			primaryCreditID = p.AccountID
		}
	}
	if sum != 0 {
		return Transfer{}, ErrUnbalancedPostings
	}
	ftx, err := s.checkFraud(ctx, fraudTxFromMeta(req.IdempotencyKey, fraud.OpPosting, primaryDebitID, primaryCreditID, primaryDebitAmt, req.Currency, req.Metadata))
	if err != nil {
		return Transfer{}, err
	}
	t, err := s.store.ApplyPosting(ctx, req)
	if err == nil && s.fraud != nil {
		s.fraud.Record(ftx)
	}
	return t, err
}

// AccountHistory returns every entry posted against an account, oldest first.
// The account's balance is always the sum of these entries.
func (s *Service) AccountHistory(ctx context.Context, accountID string) ([]Entry, error) {
	return s.store.AccountEntries(ctx, accountID)
}

// GetTransfer looks up a transfer by ID.
func (s *Service) GetTransfer(ctx context.Context, id string) (Transfer, bool, error) {
	return s.store.GetTransfer(ctx, id)
}

// Authorize reserves funds in the source account (an authorization hold). The
// money is fenced off (reducing Available) but not moved until the hold is
// captured.
func (s *Service) Authorize(ctx context.Context, req AuthorizeRequest) (Hold, error) {
	if req.Amount <= 0 {
		return Hold{}, ErrInvalidAmount
	}
	if req.FromAccountID == req.ToAccountID {
		return Hold{}, ErrSameAccount
	}
	if req.IdempotencyKey == "" {
		return Hold{}, ErrMissingIdempotencyKey
	}
	ftx, err := s.checkFraud(ctx, fraudTxFromMeta(req.IdempotencyKey, fraud.OpAuthorize, req.FromAccountID, req.ToAccountID, req.Amount, "", req.Metadata))
	if err != nil {
		return Hold{}, err
	}
	h, err := s.store.Authorize(ctx, req, s.now())
	if err == nil && s.fraud != nil {
		s.fraud.Record(ftx)
	}
	return h, err
}

// Capture settles all or part of a hold, moving the captured amount and
// releasing any remainder. Safe to retry with the same key.
func (s *Service) Capture(ctx context.Context, req CaptureRequest) (Transfer, error) {
	if req.Amount <= 0 {
		return Transfer{}, ErrInvalidAmount
	}
	if req.IdempotencyKey == "" {
		return Transfer{}, ErrMissingIdempotencyKey
	}
	return s.store.Capture(ctx, req, s.now())
}

// Void releases a hold without moving money. Idempotent.
func (s *Service) Void(ctx context.Context, holdID string) (Hold, error) {
	return s.store.Void(ctx, holdID)
}

// GetHold looks up a hold by ID.
func (s *Service) GetHold(ctx context.Context, id string) (Hold, bool, error) {
	return s.store.GetHold(ctx, id)
}

// ExpireHolds releases all holds whose deadline has passed, returning the count.
func (s *Service) ExpireHolds(ctx context.Context) (int, error) {
	return s.store.ExpireHolds(ctx, s.now())
}

// Balance returns the settled balance of an account.
func (s *Service) Balance(ctx context.Context, accountID string) (Money, error) {
	a, err := s.store.GetAccount(ctx, accountID)
	if err != nil {
		return 0, err
	}
	return a.Balance, nil
}

// Account returns the full account, including Held and Available, so a caller
// can see how much is reserved versus spendable.
func (s *Service) Account(ctx context.Context, id string) (Account, error) {
	return s.store.GetAccount(ctx, id)
}

// CreateAccount registers an account with a starting balance. Safe to retry:
// an identical re-create is a no-op, while re-creating an existing account with
// different attributes returns ErrAccountExists rather than resetting money.
func (s *Service) CreateAccount(ctx context.Context, id, currency string, opening Money) error {
	return s.store.CreateAccount(ctx, Account{ID: id, Currency: currency, Balance: opening})
}

// EvaluateFraud scores a prospective transaction against the configured
// FraudChecker without moving funds or mutating velocity history.
func (s *Service) EvaluateFraud(ctx context.Context, tx fraud.TransactionContext) (fraud.Assessment, error) {
	if s.fraud == nil {
		return fraud.Assessment{Decision: fraud.DecisionAllow, EvaluatedAt: s.now()}, nil
	}
	enriched := s.enrichFraudTx(ctx, tx)
	return s.fraud.Evaluate(ctx, enriched)
}

func (s *Service) checkFraud(ctx context.Context, tx fraud.TransactionContext) (fraud.TransactionContext, error) {
	if s.fraud == nil {
		return tx, nil
	}
	enriched := s.enrichFraudTx(ctx, tx)
	assessment, err := s.fraud.Evaluate(ctx, enriched)
	if err != nil {
		return enriched, err
	}
	if assessment.Decision == fraud.DecisionBlock && !assessment.DryRun {
		return enriched, &FraudError{Assessment: assessment}
	}
	return enriched, nil
}

func (s *Service) enrichFraudTx(ctx context.Context, tx fraud.TransactionContext) fraud.TransactionContext {
	if tx.Timestamp.IsZero() {
		tx.Timestamp = s.now()
	}
	if tx.FromAccountID != "" {
		if a, err := s.store.GetAccount(ctx, tx.FromAccountID); err == nil {
			tx.FromBalance = int64(a.Balance)
			tx.FromAvailable = int64(a.Available())
			if tx.Currency == "" {
				tx.Currency = a.Currency
			}
		}
		if entries, err := s.store.AccountEntries(ctx, tx.FromAccountID); err == nil {
			tx.FromHistoryCount = len(entries)
			tx.HistoryCountKnown = true
		}
	}
	if tx.ToAccountID != "" {
		if dest, err := s.store.GetAccount(ctx, tx.ToAccountID); err == nil {
			tx.ToBalance = int64(dest.Balance)
			tx.ToBalanceKnown = true
		}
	}
	return tx
}

func fraudTxFromMeta(key string, op fraud.OperationType, fromID, toID string, amount Money, currency string, meta *FraudMetadata) fraud.TransactionContext {
	tx := fraud.TransactionContext{
		IdempotencyKey: key,
		Operation:      op,
		FromAccountID:  fromID,
		ToAccountID:    toID,
		Amount:         int64(amount),
		Currency:       currency,
	}
	if meta != nil {
		tx.PaymentMethod = meta.PaymentMethod
		tx.Category = meta.Category
		tx.Country = meta.Country
		tx.AccountCountry = meta.AccountCountry
		tx.DeviceID = meta.DeviceID
		tx.IPAddress = meta.IPAddress
	}
	return tx
}
