// Author: kevingeorge
//
// Package fx implements multi-currency FX conversion on top of the
// single-currency double-entry ledger using currency-specific FX clearing
// accounts and exact integer minor-unit rate ratios.
package fx

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/mkmbhs/ledger"
)

var (
	ErrUnsupportedPair    = errors.New("fx: unsupported currency pair")
	ErrSameCurrency       = errors.New("fx: source and destination currencies are identical")
	ErrInvalidAmount      = errors.New("fx: amount must be positive")
	ErrMissingIdempotency = errors.New("fx: idempotency key is required")
)

// Rate expresses a conversion ratio as Num / Den (in minor units).
type Rate struct {
	From string `json:"from"`
	To   string `json:"to"`
	Num  int64  `json:"num"`
	Den  int64  `json:"den"`
}

// ConvertRequest converts Amount in FromAccountID's currency into ToAccountID's currency.
type ConvertRequest struct {
	IdempotencyKey string
	FromAccountID  string
	ToAccountID    string
	Amount         int64
}

// ConversionResult records both single-currency legs of the FX settlement.
type ConversionResult struct {
	FromCurrency    string          `json:"from_currency"`
	ToCurrency      string          `json:"to_currency"`
	SourceAmount    int64           `json:"source_amount"`
	ConvertedAmount int64           `json:"converted_amount"`
	Rate            Rate            `json:"rate"`
	DebitTransfer   ledger.Transfer `json:"debit_transfer"`
	CreditTransfer  ledger.Transfer `json:"credit_transfer"`
}

// LedgerClient is the subset of ledger.Service needed by FX settlement.
type LedgerClient interface {
	CreateAccount(ctx context.Context, id, currency string, opening ledger.Money) error
	Account(ctx context.Context, id string) (ledger.Account, error)
	Transfer(ctx context.Context, req ledger.TransferRequest) (ledger.Transfer, error)
}

// Service performs deterministic integer FX conversions.
type Service struct {
	ledger LedgerClient
	rates  map[string]Rate
}

// New returns an FX Service with default major currency pairs.
func New(led LedgerClient) *Service {
	s := &Service{ledger: led, rates: make(map[string]Rate)}
	for _, r := range []Rate{
		{From: "USD", To: "EUR", Num: 920, Den: 1000},
		{From: "EUR", To: "USD", Num: 1087, Den: 1000},
		{From: "USD", To: "GBP", Num: 790, Den: 1000},
		{From: "GBP", To: "USD", Num: 1265, Den: 1000},
		{From: "USD", To: "INR", Num: 84000, Den: 1000},
		{From: "INR", To: "USD", Num: 12, Den: 1000},
	} {
		s.rates[pairKey(r.From, r.To)] = r
	}
	return s
}

func pairKey(from, to string) string {
	return strings.ToUpper(from) + "->" + strings.ToUpper(to)
}

func (s *Service) Rates() []Rate {
	out := make([]Rate, 0, len(s.rates))
	for _, r := range s.rates {
		out = append(out, r)
	}
	return out
}

func (s *Service) Convert(ctx context.Context, req ConvertRequest) (ConversionResult, error) {
	if req.IdempotencyKey == "" {
		return ConversionResult{}, ErrMissingIdempotency
	}
	if req.Amount <= 0 {
		return ConversionResult{}, ErrInvalidAmount
	}

	fromAcct, err := s.ledger.Account(ctx, req.FromAccountID)
	if err != nil {
		return ConversionResult{}, err
	}
	toAcct, err := s.ledger.Account(ctx, req.ToAccountID)
	if err != nil {
		return ConversionResult{}, err
	}
	if strings.EqualFold(fromAcct.Currency, toAcct.Currency) {
		return ConversionResult{}, ErrSameCurrency
	}

	r, ok := s.rates[pairKey(fromAcct.Currency, toAcct.Currency)]
	if !ok {
		return ConversionResult{}, fmt.Errorf("%w: %s->%s", ErrUnsupportedPair, fromAcct.Currency, toAcct.Currency)
	}
	converted := (req.Amount * r.Num) / r.Den
	if converted <= 0 {
		return ConversionResult{}, ErrInvalidAmount
	}

	// Ensure FX clearing accounts exist for both currencies (seeded with clearing liquidity).
	fromClearing := "fx:clearing:" + strings.ToUpper(fromAcct.Currency)
	toClearing := "fx:clearing:" + strings.ToUpper(toAcct.Currency)
	_ = s.ledger.CreateAccount(ctx, fromClearing, strings.ToUpper(fromAcct.Currency), 1_000_000_000)
	_ = s.ledger.CreateAccount(ctx, toClearing, strings.ToUpper(toAcct.Currency), 1_000_000_000)

	debitTr, err := s.ledger.Transfer(ctx, ledger.TransferRequest{
		IdempotencyKey: req.IdempotencyKey + "-fx-debit",
		FromAccountID:  req.FromAccountID,
		ToAccountID:    fromClearing,
		Amount:         ledger.Money(req.Amount),
	})
	if err != nil {
		return ConversionResult{}, err
	}

	creditTr, err := s.ledger.Transfer(ctx, ledger.TransferRequest{
		IdempotencyKey: req.IdempotencyKey + "-fx-credit",
		FromAccountID:  toClearing,
		ToAccountID:    req.ToAccountID,
		Amount:         ledger.Money(converted),
	})
	if err != nil {
		return ConversionResult{}, err
	}

	return ConversionResult{
		FromCurrency:    fromAcct.Currency,
		ToCurrency:      toAcct.Currency,
		SourceAmount:    req.Amount,
		ConvertedAmount: converted,
		Rate:            r,
		DebitTransfer:   debitTr,
		CreditTransfer:  creditTr,
	}, nil
}
