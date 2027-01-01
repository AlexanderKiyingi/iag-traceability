package consumer

import "testing"

func TestCopiedFromSCM(t *testing.T) {
	c := &Consumer{cfg: Config{SCMCopied: true}}
	for _, typ := range []string{"scm.batch.stage_changed", "scm.intake.received", "scm.lot.qr_published"} {
		if !c.copiedFromSCM("iag.supply-chain", typ) {
			t.Fatalf("%s from SCM should be skipped while the copy runs", typ)
		}
	}
	// This service's own QR events must still be recorded.
	if c.copiedFromSCM("iag.traceability", "scm.lot.qr_published") {
		t.Fatal("own qr_published must not be skipped")
	}
	// Facts SCM does not write to trace_events still come only by Kafka.
	for _, typ := range []string{"scm.lot.assembled", "scm.party.created", "scm.farm.registered"} {
		if c.copiedFromSCM("iag.supply-chain", typ) {
			t.Fatalf("%s is Kafka-only and must be recorded", typ)
		}
	}
	c.cfg.SCMCopied = false
	if c.copiedFromSCM("iag.supply-chain", "scm.intake.received") {
		t.Fatal("without the copy, Kafka is the only path")
	}
}

func TestRunCompletedHandling(t *testing.T) {
	c := &Consumer{cfg: Config{ProductionTopic: "iag.production"}}
	roast := map[string]any{"batch_business_id": "BAT-1", "process": "Roast", "run_id": "r1", "version": 3}
	if !c.notOurs("iag.production", "mes.run.completed", roast) {
		t.Fatal("run.completed for a roast duplicates mes.roast.completed")
	}
	hull := map[string]any{"batch_business_id": "BAT-1", "process": "hulling", "run_id": "r2", "version": 4}
	if c.notOurs("iag.production", "mes.run.completed", hull) {
		t.Fatal("run.completed is the only completion for hulling")
	}
	if a, b := idempotencyKeyFor("ev-a", "mes.run.completed", hull), idempotencyKeyFor("ev-b", "mes.run.completed", hull); a != b {
		t.Fatalf("double-sent completion must share a key: %q vs %q", a, b)
	}
	if got := idempotencyKeyFor("ev-a", "mes.roast.completed", roast); got != "ev-a" {
		t.Fatalf("other events keep their id, got %q", got)
	}
	cases := map[string]string{
		"mes.roast.started": "ROAST_STARTED", "mes.roast.completed": "ROAST_COMPLETE",
		"mes.stage.advanced": "STAGE_ADVANCED", "mes.run.completed": "RUN_COMPLETE",
	}
	for in, want := range cases {
		if got, ent, id := mapEvent(in, hull); got != want || ent != "batch" || id != "BAT-1" {
			t.Fatalf("%s: (%q,%q,%q)", in, got, ent, id)
		}
	}
	if got, ent, id := mapEvent("scm.lot.qr_revoked", map[string]any{"lot_business_id": "LOT-1"}); got != "LOT_QR_REVOKED" || ent != "lot" || id != "LOT-1" {
		t.Fatalf("qr_revoked: (%q,%q,%q)", got, ent, id)
	}
}
