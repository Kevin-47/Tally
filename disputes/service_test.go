// Author: kevingeorge
package disputes

import (
	"context"
	"testing"

	"github.com/mkmbhs/ledger"
)

func TestDisputes_RefundAndChargebackWonLost(t *testing.T) {
	led := ledger.New(ledger.NewMemStore())
	ctx := context.Background()
	_ = led.CreateAccount(ctx, "merchant", "USD", 20_000)
	_ = led.CreateAccount(ctx, "customer", "USD", 0)

	svc := New(NewMemStore(), led)

	// 1) Partial refund moves 3,000 back to customer.
	ref, err := svc.Refund(ctx, RefundRequest{
		IdempotencyKey: "ref-1",
		OrderID:        "ord-1",
		MerchantID:     "merchant",
		CustomerID:     "customer",
		Amount:         3_000,
		Reason:         "damaged item",
	})
	if err != nil || ref.Amount != 3_000 {
		t.Fatalf("Refund: err=%v ref=%+v", err, ref)
	}

	// 2) Open dispute (5,000 held) -> Won (voided back to merchant available).
	dWon, err := svc.OpenDispute(ctx, OpenDisputeRequest{
		IdempotencyKey: "disp-won",
		MerchantID:     "merchant",
		CustomerID:     "customer",
		Amount:         5_000,
		Reason:         "unrecognized charge",
	})
	if err != nil || dWon.Status != DisputeOpen {
		t.Fatalf("OpenDispute: err=%v d=%+v", err, dWon)
	}
	resWon, err := svc.ResolveDispute(ctx, dWon.ID, "won")
	if err != nil || resWon.Status != DisputeWon {
		t.Fatalf("ResolveDispute won: err=%v d=%+v", err, resWon)
	}

	// 3) Open dispute (4,000 held) -> Lost (captured and paid out to customer).
	dLost, err := svc.OpenDispute(ctx, OpenDisputeRequest{
		IdempotencyKey: "disp-lost",
		MerchantID:     "merchant",
		CustomerID:     "customer",
		Amount:         4_000,
		Reason:         "fraudulent chargeback",
	})
	if err != nil {
		t.Fatalf("OpenDispute lost: %v", err)
	}
	resLost, err := svc.ResolveDispute(ctx, dLost.ID, "lost")
	if err != nil || resLost.Status != DisputeLost || resLost.TransferID == "" {
		t.Fatalf("ResolveDispute lost: err=%v d=%+v", err, resLost)
	}

	merchBal, _ := led.Balance(ctx, "merchant")
	custBal, _ := led.Balance(ctx, "customer")
	if merchBal != 13_000 || custBal != 7_000 {
		t.Fatalf("final balances merchant=%d customer=%d, want 13000 / 7000", merchBal, custBal)
	}
}
