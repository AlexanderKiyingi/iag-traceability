package consumer

import (
	"testing"
	"time"
)

func TestMapEvent_QCHoldReleaseAndStock(t *testing.T) {
	data := map[string]any{"batch_business_id": "BAT-7"}
	cases := []struct{ in, mapped string }{
		{"qc.batch.held", "QC_HELD"},
		{"qc.batch.released", "QC_RELEASED"},
		{"warehouse.movement.posted", "STOCK_MOVED"},
		// Same moves as warehouse.movement.posted; mapping them would record
		// each production consume/output twice.
		{"warehouse.production.consumed", ""},
		{"warehouse.production.output", ""},
	}
	for _, tc := range cases {
		mapped, entity, id := mapEvent(tc.in, data)
		if mapped != tc.mapped {
			t.Fatalf("%s: mapped %q, want %q", tc.in, mapped, tc.mapped)
		}
		if mapped != "" && (entity != "batch" || id != "BAT-7") {
			t.Fatalf("%s: entity (%q,%q)", tc.in, entity, id)
		}
	}
	if got := sourceFor("warehouse.movement.posted"); got != "iag-warehouse" {
		t.Fatalf("source %q", got)
	}
}

func TestIsSharedTopic(t *testing.T) {
	c := &Consumer{cfg: Config{SupplyChainTopic: "iag.supply-chain", ProductionTopic: "iag.production",
		QualityTopic: "iag.quality", OperationsTopic: "iag.operations"}}
	if !c.isSharedTopic("iag.operations") {
		t.Fatal("iag.operations should be shared")
	}
	if c.isSharedTopic("iag.quality") {
		t.Fatal("own topic must keep dead-lettering")
	}
	// Misconfigured onto one of our own topics: unmapped events still dead-letter.
	c.cfg.OperationsTopic = "iag.quality"
	if c.isSharedTopic("iag.quality") {
		t.Fatal("shared topic equal to an own topic must not suppress dead-letters")
	}
	c.cfg.OperationsTopic = ""
	if c.isSharedTopic("iag.operations") {
		t.Fatal("disabled operations topic")
	}
	if !skipWithoutEntity("warehouse.movement.posted") || skipWithoutEntity("qc.batch.held") {
		t.Fatal("only stock moves are skipped without a batch")
	}
}

func TestEventTime(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	if got := eventTime("2026-12-01T08:30:00Z", now); !got.Equal(time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)) {
		t.Fatalf("past event time: %v", got)
	}
	for _, raw := range []string{"", "not a time", "2027-01-01T00:00:00Z"} {
		if got := eventTime(raw, now); !got.Equal(now) {
			t.Fatalf("%q: got %v, want now", raw, got)
		}
	}
}

func TestNotOurs(t *testing.T) {
	c := &Consumer{cfg: Config{QualityTopic: "iag.quality", OperationsTopic: "iag.operations"}}
	if !c.notOurs("iag.operations", "dms.dispatch.created", nil) {
		t.Fatal("foreign event on shared topic should be skipped")
	}
	if c.notOurs("iag.quality", "qc.alert.raised", nil) {
		t.Fatal("unmapped event on own topic must reach the dead-letter path")
	}
	if !c.notOurs("iag.operations", "warehouse.movement.posted", map[string]any{"sku": "SPARE-1"}) {
		t.Fatal("stock move without a batch should be skipped")
	}
	if c.notOurs("iag.operations", "warehouse.movement.posted", map[string]any{"batch_business_id": "BAT-1"}) {
		t.Fatal("coffee batch move must be recorded")
	}
}
