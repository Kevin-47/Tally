// Author: kevingeorge
package reconcile

import "testing"

func TestEvaluateInMemory_CleanAndMismatch(t *testing.T) {
	clean := EvaluateInMemory(
		map[string][]int64{"tr-1": {-500, 500}},
		[]struct {
			ID                string
			Status            string
			CaptureTransferID string
		}{{ID: "ord-1", Status: "CONFIRMED", CaptureTransferID: "tr-1"}},
	)
	if clean.Status != "clean" || clean.MismatchesFound != 0 {
		t.Fatalf("expected clean report, got %+v", clean)
	}

	bad := EvaluateInMemory(
		map[string][]int64{"tr-bad": {-500, 400}},
		[]struct {
			ID                string
			Status            string
			CaptureTransferID string
		}{
			{ID: "ord-missing", Status: "CONFIRMED", CaptureTransferID: "missing"},
			{ID: "ord-leak", Status: "REJECTED", CaptureTransferID: "tr-bad"},
		},
	)
	if bad.Status != "mismatch" || bad.MismatchesFound != 3 {
		t.Fatalf("expected 3 mismatches, got %+v", bad)
	}
}
