// Author: kevingeorge
package order

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mkmbhs/ledger"
	"github.com/mkmbhs/ledger/internal/redislock"
	"github.com/mkmbhs/ledger/inventory"
)

// InventoryClient is the subset of inventory.Service used by the saga.
type InventoryClient interface {
	Reserve(ctx context.Context, req inventory.ReserveRequest) (inventory.Reservation, error)
	Commit(ctx context.Context, reservationID string) (inventory.Reservation, error)
	Release(ctx context.Context, reservationID string) (inventory.Reservation, error)
}

// LedgerClient is the subset of ledger.Service used by the saga.
type LedgerClient interface {
	Authorize(ctx context.Context, req ledger.AuthorizeRequest) (ledger.Hold, error)
	Capture(ctx context.Context, req ledger.CaptureRequest) (ledger.Transfer, error)
	Void(ctx context.Context, holdID string) (ledger.Hold, error)
}

// Orchestrator drives checkout orders through the persisted saga state machine
// with distributed locking (Redis) and automatic compensations.
type Orchestrator struct {
	store  Store
	inv    InventoryClient
	ledger LedgerClient
	locker redislock.Locker
}

// NewOrchestrator constructs an Order Saga Orchestrator. If locker is nil, an
// in-memory Locker is used.
func NewOrchestrator(store Store, inv InventoryClient, led LedgerClient, locker redislock.Locker) *Orchestrator {
	if locker == nil {
		locker = redislock.NewMemLocker()
	}
	return &Orchestrator{
		store:  store,
		inv:    inv,
		ledger: led,
		locker: locker,
	}
}

// PlaceOrder creates (or idempotently replays) an order and drives its saga to
// completion or compensation.
func (o *Orchestrator) PlaceOrder(ctx context.Context, req CreateOrderRequest) (Order, []SagaStep, error) {
	if req.IdempotencyKey == "" {
		return Order{}, nil, ErrMissingIdempotencyKey
	}
	if req.CustomerAccountID == "" || req.MerchantAccountID == "" || req.SKU == "" || req.Quantity <= 0 || req.Amount <= 0 {
		return Order{}, nil, ErrInvalidOrder
	}
	if req.Currency == "" {
		req.Currency = "USD"
	}
	if req.ReservationTTL <= 0 {
		req.ReservationTTL = 5 * time.Minute
	}

	unlock, err := o.locker.Acquire(ctx, "order:"+req.IdempotencyKey, 15*time.Second)
	if err != nil {
		return Order{}, nil, err
	}
	defer unlock(context.Background())

	ord, existed, err := o.store.CreateOrder(ctx, Order{
		IdempotencyKey:    req.IdempotencyKey,
		CustomerAccountID: req.CustomerAccountID,
		MerchantAccountID: req.MerchantAccountID,
		SKU:               req.SKU,
		Quantity:          req.Quantity,
		Amount:            req.Amount,
		Currency:          req.Currency,
		Status:            StatusPending,
	})
	if err != nil {
		return Order{}, nil, err
	}
	if !existed {
		_ = o.store.RecordStep(ctx, ord.ID, "OrderCreated", StatusPending, "order persisted")
	}
	if ord.Status.IsTerminal() {
		steps, _ := o.store.GetSteps(ctx, ord.ID)
		return ord, steps, nil
	}

	ord, err = o.advance(ctx, ord, req.ReservationTTL, req.Metadata)
	steps, _ := o.store.GetSteps(ctx, ord.ID)
	return ord, steps, err
}

// GetOrder returns an order and its saga step audit trail.
func (o *Orchestrator) GetOrder(ctx context.Context, id string) (Order, []SagaStep, bool, error) {
	ord, ok, err := o.store.GetOrder(ctx, id)
	if err != nil || !ok {
		return Order{}, nil, ok, err
	}
	steps, err := o.store.GetSteps(ctx, id)
	return ord, steps, true, err
}

// ResumeInFlight recovers any non-terminal sagas (e.g. after a crash/restart).
func (o *Orchestrator) ResumeInFlight(ctx context.Context) (int, error) {
	inFlight, err := o.store.ListInFlight(ctx, 100)
	if err != nil {
		return 0, err
	}
	resumed := 0
	for _, ord := range inFlight {
		unlock, err := o.locker.Acquire(ctx, "order:"+ord.IdempotencyKey, 15*time.Second)
		if err != nil {
			continue // another worker holds the lock
		}
		_, _ = o.advance(ctx, ord, 5*time.Minute, nil)
		unlock(context.Background())
		resumed++
	}
	return resumed, nil
}

func (o *Orchestrator) advance(ctx context.Context, ord Order, ttl time.Duration, meta *ledger.FraudMetadata) (Order, error) {
	// Step 1: Reserve Stock (PENDING -> RESERVED)
	if ord.Status == StatusPending {
		res, err := o.inv.Reserve(ctx, inventory.ReserveRequest{
			IdempotencyKey: "saga-res-" + ord.ID,
			OrderID:        ord.ID,
			SKU:            ord.SKU,
			Quantity:       ord.Quantity,
			TTL:            ttl,
		})
		if err != nil {
			ord.Status = StatusCancelled
			ord.FailureReason = err.Error()
			_ = o.store.UpdateOrder(ctx, ord, "order.cancelled")
			_ = o.store.RecordStep(ctx, ord.ID, "StockReserveFailed", StatusCancelled, err.Error())
			return ord, nil
		}
		ord.ReservationID = res.ID
		ord.Status = StatusReserved
		if err := o.store.UpdateOrder(ctx, ord, "order.stock_reserved"); err != nil {
			return ord, err
		}
		_ = o.store.RecordStep(ctx, ord.ID, "StockReserved", StatusReserved, fmt.Sprintf("reservation=%s", res.ID))
	}

	// Step 2: Authorize Payment + Fraud Check (RESERVED -> AUTHORIZED)
	if ord.Status == StatusReserved {
		hold, err := o.ledger.Authorize(ctx, ledger.AuthorizeRequest{
			IdempotencyKey: "saga-auth-" + ord.ID,
			FromAccountID:  ord.CustomerAccountID,
			ToAccountID:    ord.MerchantAccountID,
			Amount:         ledger.Money(ord.Amount),
			ExpiresIn:      ttl,
			Metadata:       meta,
		})
		if err != nil {
			finalStatus := StatusPaymentFailed
			eventType := "order.payment_failed"
			stepName := "AuthorizationFailed"
			if errors.Is(err, ledger.ErrFraudBlocked) {
				finalStatus = StatusRejected
				eventType = "order.rejected"
				stepName = "FraudRejected"
			}
			ord = o.compensate(ctx, ord, finalStatus, eventType, stepName, err.Error())
			return ord, nil
		}
		ord.HoldID = hold.ID
		ord.Status = StatusAuthorized
		if err := o.store.UpdateOrder(ctx, ord, "order.payment_authorized"); err != nil {
			return ord, err
		}
		_ = o.store.RecordStep(ctx, ord.ID, "PaymentAuthorized", StatusAuthorized, fmt.Sprintf("hold=%s", hold.ID))
	}

	// Step 3: Capture Payment + Commit Stock (AUTHORIZED -> CONFIRMED)
	if ord.Status == StatusAuthorized {
		tr, err := o.ledger.Capture(ctx, ledger.CaptureRequest{
			IdempotencyKey: "saga-cap-" + ord.ID,
			HoldID:         ord.HoldID,
			Amount:         ledger.Money(ord.Amount),
		})
		if err != nil {
			ord = o.compensate(ctx, ord, StatusCancelled, "order.cancelled", "CaptureFailed", err.Error())
			return ord, nil
		}
		ord.CaptureTransferID = tr.ID
		if _, err := o.inv.Commit(ctx, ord.ReservationID); err != nil {
			_ = o.store.RecordStep(ctx, ord.ID, "StockCommitWarning", StatusAuthorized, err.Error())
		}
		ord.Status = StatusConfirmed
		if err := o.store.UpdateOrder(ctx, ord, "order.confirmed"); err != nil {
			return ord, err
		}
		_ = o.store.RecordStep(ctx, ord.ID, "OrderConfirmed", StatusConfirmed, fmt.Sprintf("transfer=%s", tr.ID))
	}

	// Step 4: Resume stuck COMPENSATING orders
	if ord.Status == StatusCompensating {
		ord = o.compensate(ctx, ord, StatusCancelled, "order.cancelled", "RecoveredCompensation", ord.FailureReason)
	}

	return ord, nil
}

func (o *Orchestrator) compensate(ctx context.Context, ord Order, finalStatus Status, eventType, stepName, reason string) Order {
	ord.Status = StatusCompensating
	ord.FailureReason = reason
	_ = o.store.UpdateOrder(ctx, ord, "")
	_ = o.store.RecordStep(ctx, ord.ID, stepName, StatusCompensating, reason)

	if ord.HoldID != "" {
		if _, err := o.ledger.Void(ctx, ord.HoldID); err == nil {
			_ = o.store.RecordStep(ctx, ord.ID, "AuthorizationVoided", StatusCompensating, fmt.Sprintf("hold=%s", ord.HoldID))
		}
	}
	if ord.ReservationID != "" {
		if _, err := o.inv.Release(ctx, ord.ReservationID); err == nil {
			_ = o.store.RecordStep(ctx, ord.ID, "StockReleased", StatusCompensating, fmt.Sprintf("reservation=%s", ord.ReservationID))
		}
	}

	ord.Status = finalStatus
	_ = o.store.UpdateOrder(ctx, ord, eventType)
	_ = o.store.RecordStep(ctx, ord.ID, "Compensated", finalStatus, reason)
	return ord
}
