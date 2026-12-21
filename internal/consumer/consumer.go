package consumer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"iag-traceability/backend/internal/metrics"
	"iag-traceability/backend/internal/scmclient"
	"iag-traceability/backend/internal/store"
	"iag-traceability/backend/internal/story"
)

// Config for Kafka consumers.
type Config struct {
	Brokers          []string
	GroupID          string
	SupplyChainTopic string
	ProductionTopic  string
	QualityTopic     string
	// OperationsTopic is iag.operations, shared by warehouse, DMS, ERP, fleet,
	// MES, procurement and others. Only warehouse stock movements that carry a
	// coffee batch number are recorded from it; everything else is skipped
	// without a dead-letter, because almost all of it is not ours.
	OperationsTopic string
	// SCMCopied is true when this service copies SCM's custody events from
	// SCM's own trace_events table (scmsync). SCM then also announces the same
	// facts on Kafka under unrelated event ids, so the overlapping Kafka
	// events are skipped (see copiedFromSCM) rather than recorded twice.
	SCMCopied bool
}

// scmSource is the CloudEvent source SCM stamps on its events.
const scmSource = "iag.supply-chain"

// StoryPublisher emits the lot story-updated event. Satisfied by
// *kafkabus.Publisher; an interface here keeps the consumer decoupled/testable.
type StoryPublisher interface {
	EmitLotStoryUpdated(ctx context.Context, lotBusinessID string) error
}

type Consumer struct {
	cfg     Config
	store   *store.Store
	scm     *scmclient.Client
	metrics *metrics.Counters
	pub     StoryPublisher
}

func New(cfg Config, st *store.Store, scm *scmclient.Client, m *metrics.Counters, pub StoryPublisher) *Consumer {
	if m == nil {
		m = metrics.New()
	}
	return &Consumer{cfg: cfg, store: st, scm: scm, metrics: m, pub: pub}
}

func (c *Consumer) Run(ctx context.Context) error {
	if len(c.cfg.Brokers) == 0 {
		log.Printf("traceability consumer: KAFKA_BROKERS unset — skipping")
		return nil
	}
	topics := uniqueTopics(c.cfg.SupplyChainTopic, c.cfg.ProductionTopic, c.cfg.QualityTopic, c.cfg.OperationsTopic)
	if len(topics) == 0 {
		return nil
	}

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     c.cfg.Brokers,
		GroupID:     c.cfg.GroupID,
		GroupTopics: topics,
		MinBytes:    1,
		MaxBytes:    10e6,
	})
	defer r.Close()

	log.Printf("traceability consumer: listening on %v (group=%s)", topics, c.cfg.GroupID)
	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Printf("traceability consumer fetch: %v", err)
			continue
		}
		if err := c.handleMessage(ctx, msg); err != nil {
			c.metrics.IncFailed()
			log.Printf("traceability consumer handle topic=%s: %v", msg.Topic, err)
			continue
		}
		if err := r.CommitMessages(ctx, msg); err != nil {
			log.Printf("traceability consumer commit: %v", err)
		}
	}
}

type cloudEvent struct {
	ID     string         `json:"id"`
	Type   string         `json:"type"`
	Source string         `json:"source"`
	Time   string         `json:"time"`
	Data   map[string]any `json:"data"`
}

func (c *Consumer) handleMessage(ctx context.Context, msg kafka.Message) error {
	var env cloudEvent
	if err := json.Unmarshal(msg.Value, &env); err != nil {
		return err
	}
	eventID := env.ID
	if eventID == "" {
		eventID = string(msg.Key)
	}
	if eventID == "" {
		eventID = string(msg.Value)
		if len(eventID) > 128 {
			eventID = eventID[:128]
		}
	}

	eventType := env.Type
	if eventType == "" {
		eventType = string(msg.Key)
	}
	// Events that are not ours are dropped before any database work: the
	// shared operations topic is busy, and a dedupe row per foreign event
	// would grow kafka_dedupe for nothing. Skipping is idempotent.
	if c.notOurs(msg.Topic, eventType, env.Data) || c.copiedFromSCM(env.Source, eventType) {
		c.metrics.IncSkipped()
		return nil
	}

	// Dedupe is a read-then-mark, not an insert-up-front: we only record the
	// event as seen AFTER projection succeeds. Inserting up front meant a
	// projection failure (which doesn't commit the Kafka offset) would be
	// permanently skipped on redelivery because the dedupe row already
	// existed. The single consumer-per-partition guarantee makes the
	// check-then-act safe; AppendEvent's idempotency key is the backstop.
	var seen bool
	if err := c.store.Pool().QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM kafka_dedupe WHERE event_id = $1)`, eventID,
	).Scan(&seen); err != nil {
		return err
	}
	if seen {
		c.metrics.IncDeduped()
		return nil
	}
	c.metrics.IncConsumed()

	if err := c.projectEventAt(ctx, eventID, eventType, msg.Topic, env.Data, eventTime(env.Time, time.Now().UTC())); err != nil {
		return err
	}

	_, err := c.store.Pool().Exec(ctx, `
		INSERT INTO kafka_dedupe (event_id, topic) VALUES ($1, $2)
		ON CONFLICT (event_id) DO NOTHING`, eventID, msg.Topic)
	return err
}

func (c *Consumer) projectEvent(ctx context.Context, eventID, eventType, topic string, data map[string]any) error {
	return c.projectEventAt(ctx, eventID, eventType, topic, data, time.Now().UTC())
}

// notOurs reports events read but not recorded: other services' events on the
// shared operations topic (expected, not contract drift, so no dead-letter),
// and stock moves of non-coffee stock, which carry no batch number.
func (c *Consumer) notOurs(topic, eventType string, data map[string]any) bool {
	if eventType == "mes.run.completed" && processHasOwnCompletion(data) {
		// Production sends the process's own completion event (wet mill,
		// drying, dry mill, roast) beside the generic one; that one is kept.
		return true
	}
	mappedType, _, entityID := mapEvent(eventType, data)
	if mappedType == "" {
		return c.isSharedTopic(topic)
	}
	return entityID == "" && skipWithoutEntity(eventType)
}

// copiedFromSCM reports SCM's Kafka copies of facts SCM also writes to its own
// trace_events table: stage changes, cherry intake and QR publish. While the
// scmsync copy runs, those rows arrive through it (keyed scm-migrate:<row id>)
// and SCM's Kafka event, which carries a fresh random id, would add each fact
// a second time, in the hash chain too, where it can never be removed.
// Only SCM's own events are matched: this service publishes
// scm.lot.qr_published itself (source iag.traceability), and reading that
// back is how its QR publishes are recorded.
func (c *Consumer) copiedFromSCM(source, eventType string) bool {
	if !c.cfg.SCMCopied || strings.TrimSpace(source) != scmSource {
		return false
	}
	switch eventType {
	case "scm.batch.stage_changed", "scm.intake.received", "scm.lot.qr_published":
		return true
	}
	return false
}

// processHasOwnCompletion reports a production run whose process has its own
// completion event, so mes.run.completed for it is a duplicate.
func processHasOwnCompletion(data map[string]any) bool {
	p, _ := strField(data, "process")
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "wetmill", "wet", "drying", "dry", "drymill", "roast":
		return true
	}
	return false
}

// idempotencyKeyFor is the event id, except where a publisher sends one fact
// as several events: production sends mes.run.completed twice for a process
// without its own completion event (generic process event + generic run
// event), with different ids but the same run and version.
func idempotencyKeyFor(eventID, eventType string, data map[string]any) string {
	if eventType == "mes.run.completed" {
		if run, ok := strField(data, "run_id"); ok {
			return fmt.Sprintf("mes.run.completed:%s:%v", run, data["version"])
		}
	}
	return eventID
}

// eventTime is the event's own CloudEvent time when it parses and is not in
// the future, else now. Matters when a topic is first subscribed and its
// retained history is read: those events happened then, not now.
func eventTime(raw string, now time.Time) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return now
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || t.After(now.Add(5*time.Minute)) {
		return now
	}
	return t.UTC()
}

func (c *Consumer) projectEventAt(ctx context.Context, eventID, eventType, topic string, data map[string]any, occurred time.Time) error {
	if data == nil {
		data = map[string]any{}
	}
	if c.notOurs(topic, eventType, data) {
		c.metrics.IncSkipped()
		return nil
	}
	mappedType, entityType, entityID := mapEvent(eventType, data)
	if mappedType == "" {
		// Unrecognized event type: dead-letter it instead of silently
		// dropping, so upstream contract drift is visible. Returning nil
		// lets the caller mark it deduped (no infinite reprocessing).
		log.Printf("traceability consumer: unmapped event type=%q topic=%s — dead-lettering", eventType, topic)
		c.deadLetter(ctx, eventID, topic, eventType, "unmapped_event_type", data)
		return nil
	}
	idemKey := idempotencyKeyFor(eventID, eventType, data)
	_, err := c.store.AppendEvent(ctx, store.AppendEventInput{
		OccurredAt:       occurred,
		EventType:        mappedType,
		EntityType:       entityType,
		EntityBusinessID: entityID,
		SourceService:    sourceFor(eventType),
		RelatedIDs:       data,
		Payload:          data,
		IdempotencyKey:   &idemKey,
	})
	if err != nil {
		return err
	}
	c.metrics.IncProjected()
	c.projectEntity(ctx, eventType, mappedType, entityID, data)
	if lotID, ok := strField(data, "lot_business_id"); ok && lotID != "" {
		c.maybeRebuildLotStory(ctx, lotID, data, mappedType)
	} else if bid, ok := strField(data, "batch_business_id"); ok && bid != "" {
		c.maybeRebuildLotsForBatch(ctx, bid, data, mappedType)
	}
	return nil
}

// isSharedTopic reports whether topic is the shared operations topic, where
// unmapped events are normal and must not be dead-lettered.
func (c *Consumer) isSharedTopic(topic string) bool {
	t := strings.TrimSpace(c.cfg.OperationsTopic)
	if t == "" {
		return false
	}
	// A topic also configured as one of ours (misconfiguration) keeps the
	// dead-letter behaviour, so contract drift there stays visible.
	for _, own := range []string{c.cfg.SupplyChainTopic, c.cfg.ProductionTopic, c.cfg.QualityTopic} {
		if strings.TrimSpace(own) == t {
			return false
		}
	}
	return topic == t
}

// skipWithoutEntity lists mapped events that are routinely sent without a
// coffee batch number and are then simply not ours.
func skipWithoutEntity(eventType string) bool {
	return eventType == "warehouse.movement.posted"
}

func (c *Consumer) maybeRebuildLotsForBatch(ctx context.Context, batchID string, data map[string]any, mappedType string) {
	switch mappedType {
	case "WET_MILL_STARTED", "WET_MILL_COMPLETE", "DRYING_STARTED", "DRYING_COMPLETE",
		"DRY_MILL_COMPLETE", "SAMPLE_SUBMITTED", "LAB_RESULT_RECORDED", "CHERRY_RECEIVED",
		"STAGE_CHANGED", "COA_ISSUED":
	default:
		return
	}
	if c.scm == nil || !c.scm.Enabled() {
		return
	}
	lotIDs, err := c.scm.ListLotsForBatch(ctx, batchID)
	if err != nil || len(lotIDs) == 0 {
		return
	}
	for _, lotID := range lotIDs {
		c.maybeRebuildLotStory(ctx, lotID, data, mappedType)
	}
}

func (c *Consumer) projectEntity(ctx context.Context, eventType, mappedType, entityID string, data map[string]any) {
	if entityID == "" {
		return
	}
	payload := map[string]any{}
	for k, v := range data {
		payload[k] = v
	}
	switch eventType {
	case "scm.party.created", "scm.party.updated":
		_ = c.store.UpsertEntityProjection(ctx, "party", entityID, payload)
	case "scm.farm.registered", "scm.farm.updated":
		_ = c.store.UpsertEntityProjection(ctx, "farm", entityID, payload)
	case "scm.lot.assembled":
		if mappedType == "LOT_ASSEMBLED" {
			_ = c.store.UpsertEntityProjection(ctx, "lot", entityID, payload)
		}
	}
}

func (c *Consumer) maybeRebuildLotStory(ctx context.Context, lotID string, data map[string]any, mappedType string) {
	if !story.AffectsLotStory(mappedType) {
		return
	}
	publicURL := ""
	if u, ok := strField(data, "public_url"); ok {
		publicURL = u
	}
	if composed, err := story.RebuildLotProjection(ctx, c.store, c.scm, lotID, publicURL); err == nil {
		if err := c.store.UpsertStoryProjection(ctx, lotID, composed); err == nil && c.pub != nil {
			if emitErr := c.pub.EmitLotStoryUpdated(ctx, lotID); emitErr != nil {
				log.Printf("traceability consumer: emit story_updated lot=%s: %v", lotID, emitErr)
			}
		}
	}
}

func mapEvent(eventType string, data map[string]any) (mappedType, entityType, entityID string) {
	switch eventType {
	case "scm.batch.stage_changed":
		bid, _ := strField(data, "batch_business_id")
		return "STAGE_CHANGED", "batch", bid
	case "scm.lot.qr_published":
		lid, _ := strField(data, "lot_business_id")
		return "LOT_QR_PUBLISHED", "lot", lid
	case "scm.intake.received":
		bid, _ := strField(data, "batch_business_id")
		return "CHERRY_RECEIVED", "batch", bid
	case "scm.farm.registered":
		fid, _ := strField(data, "farm_business_id")
		return "FARM_REGISTERED", "farm", fid
	case "scm.party.created":
		pid, _ := strField(data, "party_business_id")
		return "PARTY_CREATED", "party", pid
	case "scm.party.updated":
		pid, _ := strField(data, "party_business_id")
		return "PARTY_UPDATED", "party", pid
	case "scm.party.member_changed":
		// Cooperative membership add/remove. Recorded against the member farmer's
		// party entity; carries the cooperative + action in the payload.
		pid, _ := strField(data, "member_business_id")
		return "MEMBER_CHANGED", "party", pid
	case "scm.farm.updated":
		fid, _ := strField(data, "farm_business_id")
		return "FARM_UPDATED", "farm", fid
	case "scm.lot.assembled":
		lid, _ := strField(data, "lot_business_id")
		return "LOT_ASSEMBLED", "lot", lid
	case "mes.wetmill.started":
		bid, _ := strField(data, "batch_business_id")
		return "WET_MILL_STARTED", "batch", bid
	case "mes.drying.started":
		bid, _ := strField(data, "batch_business_id")
		return "DRYING_STARTED", "batch", bid
	case "mes.wetmill.completed":
		bid, _ := strField(data, "batch_business_id")
		return "WET_MILL_COMPLETE", "batch", bid
	case "mes.drying.completed":
		bid, _ := strField(data, "batch_business_id")
		return "DRYING_COMPLETE", "batch", bid
	case "mes.drymill.completed":
		bid, _ := strField(data, "batch_business_id")
		return "DRY_MILL_COMPLETE", "batch", bid
	case "qc.lab.result_recorded":
		bid, _ := strField(data, "batch_business_id")
		return "LAB_RESULT_RECORDED", "batch", bid
	case "qc.sample.submitted":
		bid, _ := strField(data, "batch_business_id")
		return "SAMPLE_SUBMITTED", "batch", bid
	case "qc.coa.issued":
		// CoA is conceptually a lot-level certificate, but QC may emit it keyed
		// by batch (every other qc.*/mes.* event carries batch_business_id). Fall
		// back to the batch entity so the event is recorded and triggers a story
		// rebuild instead of resolving to an empty entity ID and being dropped.
		if lid, ok := strField(data, "lot_business_id"); ok {
			return "COA_ISSUED", "lot", lid
		}
		bid, _ := strField(data, "batch_business_id")
		return "COA_ISSUED", "batch", bid
	case "qc.batch.held":
		// A hold, reject or rework decision, manual or raised automatically by
		// an out-of-spec result. Blocks QR publish until a later release.
		bid, _ := strField(data, "batch_business_id")
		return "QC_HELD", "batch", bid
	case "qc.batch.released":
		// Sent only once a person has signed the release.
		bid, _ := strField(data, "batch_business_id")
		return "QC_RELEASED", "batch", bid
	case "scm.lot.qr_revoked":
		// Sent by this service when a QR is revoked; reading it back is how
		// the revoke is recorded (it was dead-lettered before).
		lid, _ := strField(data, "lot_business_id")
		return "LOT_QR_REVOKED", "lot", lid
	case "mes.roast.started":
		bid, _ := strField(data, "batch_business_id")
		return "ROAST_STARTED", "batch", bid
	case "mes.roast.completed":
		bid, _ := strField(data, "batch_business_id")
		return "ROAST_COMPLETE", "batch", bid
	case "mes.stage.advanced":
		// A run moving between stages, and the start of any process other
		// than wet mill, drying and roast (hulling, grading, packing...).
		bid, _ := strField(data, "batch_business_id")
		return "STAGE_ADVANCED", "batch", bid
	case "mes.run.completed":
		// Only for processes without their own completion event; the rest
		// are skipped by notOurs.
		bid, _ := strField(data, "batch_business_id")
		return "RUN_COMPLETE", "batch", bid
	case "warehouse.movement.posted":
		// Every warehouse stock move (receipt, issue, transfer, production
		// consume/output, pick, adjustment) goes through this one event, so
		// warehouse.production.consumed/output are deliberately not mapped:
		// they would record the same move twice. Movements without a batch
		// number are skipped by the caller.
		bid, _ := strField(data, "batch_business_id")
		return "STOCK_MOVED", "batch", bid
	default:
		return "", "", ""
	}
}

// deadLetter records an event the consumer could not handle. Best-effort:
// a dead-letter write failure must not block the consumer, so the error is
// logged and swallowed.
func (c *Consumer) deadLetter(ctx context.Context, eventID, topic, eventType, reason string, data map[string]any) {
	if data == nil {
		data = map[string]any{}
	}
	// ON CONFLICT keeps the table free of duplicates if the same event is
	// redelivered before its kafka_dedupe row commits (e.g. a crash between
	// the dead-letter write and the dedupe mark). Matches the partial unique
	// index on non-empty event_id in migration 004.
	if _, err := c.store.Pool().Exec(ctx, `
		INSERT INTO kafka_dead_letter (event_id, topic, event_type, reason, payload)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (event_id) WHERE event_id <> '' DO NOTHING`, eventID, topic, eventType, reason, data); err != nil {
		log.Printf("traceability consumer: dead-letter write failed event_id=%s: %v", eventID, err)
	}
	c.metrics.IncDeadLettered()
}

func sourceFor(eventType string) string {
	switch {
	case strings.HasPrefix(eventType, "mes."):
		return "iag-mes"
	case strings.HasPrefix(eventType, "qc."):
		return "iag-quality-control"
	case strings.HasPrefix(eventType, "warehouse."):
		return "iag-warehouse"
	default:
		return "iag-supply-chain"
	}
}

func strField(data map[string]any, key string) (string, bool) {
	v, ok := data[key]
	if !ok {
		return "", false
	}
	s, ok := v.(string)
	return s, ok && s != ""
}

func uniqueTopics(parts ...string) []string {
	seen := map[string]bool{}
	var out []string
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" || seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, p)
	}
	return out
}
