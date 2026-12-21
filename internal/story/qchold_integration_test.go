package story

import (
	"context"
	"errors"
	"testing"
	"time"

	"iag-traceability/backend/internal/store"
	"iag-traceability/backend/internal/testdb"
)

// TestValidateLotPublish_QCHold_Integration: a lot with a batch whose latest QC
// decision is a hold cannot be published; a later signed release lifts it.
func TestValidateLotPublish_QCHold_Integration(t *testing.T) {
	pool := testdb.Pool(t)
	st := store.New(pool)
	ctx := context.Background()
	t0 := time.Now().UTC().Add(-time.Hour)

	mustAppend(t, st, store.AppendEventInput{
		EventType: "COA_ISSUED", EntityType: "lot", EntityBusinessID: "LOT-H",
	})
	mustAppend(t, st, store.AppendEventInput{
		EventType: "LOT_ASSEMBLED", EntityType: "lot", EntityBusinessID: "LOT-H",
		RelatedIDs: map[string]any{"batch_business_ids": []any{"BAT-H1", "BAT-H2"}},
	})
	// No QC decision yet: not a hold.
	if err := ValidateLotPublish(ctx, st, "LOT-H"); err != nil {
		t.Fatalf("no QC decision: got %v, want nil", err)
	}

	mustAppend(t, st, store.AppendEventInput{
		OccurredAt: t0, EventType: "QC_HELD", EntityType: "batch", EntityBusinessID: "BAT-H2",
	})
	var hold *QCHoldError
	if err := ValidateLotPublish(ctx, st, "LOT-H"); !errors.As(err, &hold) || len(hold.Batches) != 1 || hold.Batches[0] != "BAT-H2" {
		t.Fatalf("held batch: got %v, want QCHoldError[BAT-H2]", err)
	}

	mustAppend(t, st, store.AppendEventInput{
		OccurredAt: t0.Add(time.Minute), EventType: "QC_RELEASED", EntityType: "batch", EntityBusinessID: "BAT-H2",
	})
	if err := ValidateLotPublish(ctx, st, "LOT-H"); err != nil {
		t.Fatalf("released: got %v, want nil", err)
	}

	// A batch known only from SCM's batch list (no LOT_ASSEMBLED seen here).
	mustAppend(t, st, store.AppendEventInput{
		OccurredAt: t0, EventType: "QC_HELD", EntityType: "batch", EntityBusinessID: "BAT-X",
	})
	held, err := st.BatchesOnQCHold(ctx, "LOT-H", []string{"BAT-X"})
	if err != nil || len(held) != 1 || held[0] != "BAT-X" {
		t.Fatalf("extra batch ids: got %v %v", held, err)
	}
	// A hold on a batch of another lot does not block this one.
	if held, _ := st.BatchesOnQCHold(ctx, "LOT-H", nil); len(held) != 0 {
		t.Fatalf("unrelated hold leaked: %v", held)
	}
}
