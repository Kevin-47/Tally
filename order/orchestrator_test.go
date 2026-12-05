// Author: kevingeorge
package order

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mkmbhs/ledger"
	"github.com/mkmbhs/ledger/fraud"
	"github.com/mkmbhs/ledger/internal/redislock"
	"github.com/mkmbhs/ledger/inventory"
)

func setupSagaEnv(t *testing.T, fraudBlocklist ...string) (*Orchestrator, *inventory.Service, *ledger.Service, *MemStore) {
	t.Helper()
	ctx := context.Background()

	invSvc := inventory.New(inventory.NewMemStore())
	_ = invSvc.CreateItem(ctx, "SKU-1", "Widget", 10)

	eng := fraud.NewEngine(fraud.DefaultConfig())
	for _, id := range fraudBlocklist {
		eng.AddToBlocklist(id)
	}
	ledSvc := ledger.New(ledger.NewMemStore(), ledger.WithFraudChecker(eng))
	_ = ledSvc.CreateAccount(ctx, "alice", "USD", 50_000)
	_ = ledSvc.CreateAccount(ctx, "broke", "USD", 100)
	_ = ledSvc.CreateAccount(ctx, "bad-actor", "USD", 50_000)
	_ = ledSvc.CreateAccount(ctx, "merchant", "USD", 0)

	store := NewMemStore()
	orch := NewOrchestrator(store, invSvc, ledSvc, redislock.NewMemLocker())
	return orch, invSvc, ledSvc, store
}

func TestOrchestrator_HappyPathAndIdempotentReplay(t *testing.T) {
	orch, invSvc, ledSvc, _ := setupSagaEnv(t)
	ctx := context.Background()

	req := CreateOrderRequest{
		IdempotencyKey:    "ord-happy-1",
		CustomerAccountID: "alice",
		MerchantAccountID: "merchant",
		SKU:               "SKU-1",
		Quantity:          3,
		Amount:            15_000,
		Currency:          "USD",
		ReservationTTL:    time.Minute,
	}
	ord, steps, err := orch.PlaceOrder(ctx, req)
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if ord.Status != StatusConfirmed || ord.CaptureTransferID == "" || len(steps) < 4 {
		t.Fatalf("got status=%s steps=%d, want CONFIRMED", ord.Status, len(steps))
	}

	// Idempotent replay returns the exact same confirmed order without double-charging.
	replay, _, err := orch.PlaceOrder(ctx, req)
	if err != nil || replay.ID != ord.ID {
		t.Fatalf("replay mismatch: err=%v id=%s vs %s", err, replay.ID, ord.ID)
	}

	it, _ := invSvc.GetItem(ctx, "SKU-1")
	if it.Total != 7 || it.Reserved != 0 || it.Available() != 7 {
		t.Fatalf("inventory = %+v, want total=7 reserved=0", it)
	}
	aliceBal, _ := ledSvc.Balance(ctx, "alice")
	merchBal, _ := ledSvc.Balance(ctx, "merchant")
	if aliceBal != 35_000 || merchBal != 15_000 {
		t.Fatalf("balances alice=%d merchant=%d, want 35000/15000", aliceBal, merchBal)
	}
}

func TestOrchestrator_Compensations(t *testing.T) {
	ctx := context.Background()

	t.Run("fraud_reject_releases_stock", func(t *testing.T) {
		orch, invSvc, ledSvc, _ := setupSagaEnv(t, "bad-actor")
		ord, _, err := orch.PlaceOrder(ctx, CreateOrderRequest{
			IdempotencyKey:    "ord-fraud-1",
			CustomerAccountID: "bad-actor",
			MerchantAccountID: "merchant",
			SKU:               "SKU-1",
			Quantity:          4,
			Amount:            5_000,
		})
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if ord.Status != StatusRejected {
			t.Fatalf("status = %s, want REJECTED", ord.Status)
		}
		it, _ := invSvc.GetItem(ctx, "SKU-1")
		if it.Available() != 10 || it.Reserved != 0 {
			t.Fatalf("stock not released: %+v", it)
		}
		bal, _ := ledSvc.Balance(ctx, "bad-actor")
		if bal != 50_000 {
			t.Fatalf("balance changed on rejected order: %d", bal)
		}
	})

	t.Run("insufficient_funds_releases_stock", func(t *testing.T) {
		orch, invSvc, _, _ := setupSagaEnv(t)
		ord, _, err := orch.PlaceOrder(ctx, CreateOrderRequest{
			IdempotencyKey:    "ord-broke-1",
			CustomerAccountID: "broke",
			MerchantAccountID: "merchant",
			SKU:               "SKU-1",
			Quantity:          2,
			Amount:            5_000,
		})
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if ord.Status != StatusPaymentFailed {
			t.Fatalf("status = %s, want PAYMENT_FAILED", ord.Status)
		}
		it, _ := invSvc.GetItem(ctx, "SKU-1")
		if it.Available() != 10 || it.Reserved != 0 {
			t.Fatalf("stock not released: %+v", it)
		}
	})

	t.Run("stock_unavailable_cancels_immediately", func(t *testing.T) {
		orch, _, _, _ := setupSagaEnv(t)
		ord, _, err := orch.PlaceOrder(ctx, CreateOrderRequest{
			IdempotencyKey:    "ord-nostock-1",
			CustomerAccountID: "alice",
			MerchantAccountID: "merchant",
			SKU:               "SKU-1",
			Quantity:          99,
			Amount:            5_000,
		})
		if err != nil {
			t.Fatalf("PlaceOrder: %v", err)
		}
		if ord.Status != StatusCancelled {
			t.Fatalf("status = %s, want CANCELLED", ord.Status)
		}
	})
}

type failingCaptureLedger struct {
	LedgerClient
}

func (f failingCaptureLedger) Capture(_ context.Context, _ ledger.CaptureRequest) (ledger.Transfer, error) {
	return ledger.Transfer{}, errors.New("stripe gateway timeout")
}

func TestOrchestrator_CaptureFailureVoidsHoldAndReleasesStock(t *testing.T) {
	ctx := context.Background()
	invSvc := inventory.New(inventory.NewMemStore())
	_ = invSvc.CreateItem(ctx, "SKU-1", "Widget", 10)
	ledSvc := ledger.New(ledger.NewMemStore())
	_ = ledSvc.CreateAccount(ctx, "alice", "USD", 50_000)
	_ = ledSvc.CreateAccount(ctx, "merchant", "USD", 0)

	orch := NewOrchestrator(NewMemStore(), invSvc, failingCaptureLedger{ledSvc}, redislock.NewMemLocker())
	ord, _, err := orch.PlaceOrder(ctx, CreateOrderRequest{
		IdempotencyKey:    "ord-cap-fail",
		CustomerAccountID: "alice",
		MerchantAccountID: "merchant",
		SKU:               "SKU-1",
		Quantity:          3,
		Amount:            10_000,
	})
	if err != nil {
		t.Fatalf("PlaceOrder: %v", err)
	}
	if ord.Status != StatusCancelled {
		t.Fatalf("status = %s, want CANCELLED", ord.Status)
	}
	it, _ := invSvc.GetItem(ctx, "SKU-1")
	if it.Available() != 10 || it.Reserved != 0 {
		t.Fatalf("stock not released: %+v", it)
	}
	acct, _ := ledSvc.Account(ctx, "alice")
	if acct.Held != 0 || acct.Available() != 50_000 {
		t.Fatalf("hold not voided: %+v", acct)
	}
}

func TestOrchestrator_CrashRecovery(t *testing.T) {
	orch, invSvc, ledSvc, store := setupSagaEnv(t)
	ctx := context.Background()

	// Simulate a crash right after StockReserved + PaymentAuthorized.
	res, _ := invSvc.Reserve(ctx, inventory.ReserveRequest{
		IdempotencyKey: "crash-res", OrderID: "ord-crash", SKU: "SKU-1", Quantity: 2, TTL: time.Minute,
	})
	hold, _ := ledSvc.Authorize(ctx, ledger.AuthorizeRequest{
		IdempotencyKey: "crash-auth", FromAccountID: "alice", ToAccountID: "merchant", Amount: 4_000,
	})
	_, _, _ = store.CreateOrder(ctx, Order{
		ID:                "ord-crash",
		IdempotencyKey:    "crash-key",
		CustomerAccountID: "alice",
		MerchantAccountID: "merchant",
		SKU:               "SKU-1",
		Quantity:          2,
		Amount:            4_000,
		Currency:          "USD",
		Status:            StatusAuthorized,
		ReservationID:     res.ID,
		HoldID:            hold.ID,
	})

	resumed, err := orch.ResumeInFlight(ctx)
	if err != nil || resumed != 1 {
		t.Fatalf("ResumeInFlight: resumed=%d err=%v, want 1", resumed, err)
	}
	got, _, ok, _ := orch.GetOrder(ctx, "ord-crash")
	if !ok || got.Status != StatusConfirmed {
		t.Fatalf("recovered order = %+v, want CONFIRMED", got)
	}
}
