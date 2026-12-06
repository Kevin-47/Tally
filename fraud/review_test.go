// Author: kevingeorge
package fraud

import (
	"context"
	"testing"
)

func TestMemReviewStore_WorkflowAndDatasetExport(t *testing.T) {
	st := NewMemReviewStore()
	ctx := context.Background()

	rec, err := st.SaveAssessment(ctx, TransactionContext{
		IdempotencyKey: "k1",
		Operation:      OpTransfer,
		FromAccountID:  "alice",
		ToAccountID:    "bob",
		Amount:         90_000,
		Currency:       "USD",
	}, Assessment{
		Score:    65,
		Decision: DecisionReview,
		Signals:  []Signal{{RuleID: "high_amount", Score: 25}},
	})
	if err != nil || rec.ReviewStatus != ReviewPending {
		t.Fatalf("SaveAssessment: err=%v rec=%+v", err, rec)
	}

	resolved, err := st.ResolveReview(ctx, rec.ID, ReviewRejected, "confirmed mule")
	if err != nil || resolved.ReviewStatus != ReviewRejected {
		t.Fatalf("ResolveReview: err=%v rec=%+v", err, resolved)
	}

	ds, err := st.ExportDataset(ctx, 10)
	if err != nil || len(ds) != 1 || ds[0].Label != 1 {
		t.Fatalf("ExportDataset: err=%v ds=%+v", err, ds)
	}
}
