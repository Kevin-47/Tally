// Author: kevingeorge
//
// Package order implements the orchestrated checkout saga coordinating
// Inventory reservations, Fraud-checked Ledger holds, and payment captures
// with persisted state transitions and compensations.
package order

import (
	"context"
	"errors"
	"time"

	"github.com/mkmbhs/ledger"
)

// Status represents the persisted saga state of an order.
type Status string

const (
	StatusPending       Status = "PENDING"
	StatusReserved      Status = "RESERVED"
	StatusAuthorized    Status = "AUTHORIZED"
	StatusConfirmed     Status = "CONFIRMED"
	StatusCompensating  Status = "COMPENSATING"
	StatusCancelled     Status = "CANCELLED"
	StatusRejected      Status = "REJECTED"
	StatusPaymentFailed Status = "PAYMENT_FAILED"
)

// IsTerminal reports whether the order has reached a final state.
func (s Status) IsTerminal() bool {
	switch s {
	case StatusConfirmed, StatusCancelled, StatusRejected, StatusPaymentFailed:
		return true
	default:
		return false
	}
}

// Order is the persisted saga record.
type Order struct {
	ID                string    `json:"id"`
	IdempotencyKey    string    `json:"idempotency_key"`
	CustomerAccountID string    `json:"customer_account_id"`
	MerchantAccountID string    `json:"merchant_account_id"`
	SKU               string    `json:"sku"`
	Quantity          int64     `json:"quantity"`
	Amount            int64     `json:"amount"`
	Currency          string    `json:"currency"`
	Status            Status    `json:"status"`
	ReservationID     string    `json:"reservation_id,omitempty"`
	HoldID            string    `json:"hold_id,omitempty"`
	CaptureTransferID string    `json:"capture_transfer_id,omitempty"`
	FailureReason     string    `json:"failure_reason,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}

// SagaStep records an immutable audit entry for each saga transition.
type SagaStep struct {
	ID        string    `json:"id"`
	OrderID   string    `json:"order_id"`
	Step      string    `json:"step"`
	Status    Status    `json:"status"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// CreateOrderRequest starts (or idempotently replays) a checkout saga.
type CreateOrderRequest struct {
	IdempotencyKey    string
	CustomerAccountID string
	MerchantAccountID string
	SKU               string
	Quantity          int64
	Amount            int64
	Currency          string
	ReservationTTL    time.Duration
	Metadata          *ledger.FraudMetadata
}

// Store persists orders and saga step audit logs.
type Store interface {
	CreateOrder(ctx context.Context, o Order) (Order, bool, error)
	GetOrder(ctx context.Context, id string) (Order, bool, error)
	UpdateOrder(ctx context.Context, o Order, eventType string) error
	ListInFlight(ctx context.Context, limit int) ([]Order, error)
	RecordStep(ctx context.Context, orderID, step string, status Status, detail string) error
	GetSteps(ctx context.Context, orderID string) ([]SagaStep, error)
}

var (
	ErrMissingIdempotencyKey = errors.New("order: idempotency key is required")
	ErrInvalidOrder          = errors.New("order: customer, merchant, sku, positive quantity, and positive amount are required")
	ErrOrderNotFound         = errors.New("order: not found")
	ErrIdempotencyConflict   = errors.New("order: idempotency key reused with different parameters")
)
