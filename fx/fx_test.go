// Author: kevingeorge
package fx

import (
	"context"
	"testing"

	"github.com/mkmbhs/ledger"
)

func TestFX_ConvertPreservesSingleCurrencyInvariant(t *testing.T) {
	led := ledger.New(ledger.NewMemStore())
	ctx := context.Background()
	_ = led.CreateAccount(ctx, "alice-usd", "USD", 10_000)
	_ = led.CreateAccount(ctx, "alice-eur", "EUR", 0)

	svc := New(led)
	res, err := svc.Convert(ctx, ConvertRequest{
		IdempotencyKey: "fx-1",
		FromAccountID:  "alice-usd",
		ToAccountID:    "alice-eur",
		Amount:         10_000, // $100.00 -> €92.00
	})
	if err != nil {
		t.Fatalf("Convert: %v", err)
	}
	if res.ConvertedAmount != 9200 {
		t.Fatalf("converted = %d, want 9200", res.ConvertedAmount)
	}
	usdBal, _ := led.Balance(ctx, "alice-usd")
	eurBal, _ := led.Balance(ctx, "alice-eur")
	if usdBal != 0 || eurBal != 9200 {
		t.Fatalf("balances usd=%d eur=%d, want 0 / 9200", usdBal, eurBal)
	}
}
