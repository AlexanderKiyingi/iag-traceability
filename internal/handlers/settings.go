package handlers

import (
	"github.com/alvor-technologies/iag-platform-go/settings"

	"iag-traceability/backend/internal/config"
	"iag-traceability/backend/internal/notify"
)

// hiddenSettings are variables this service reads that IAG Admin does not
// list: secrets it must never show and platform plumbing (ports, audiences,
// topics, migrations, signing and vault details) nobody should change from a
// settings page. settings_test.go fails when config reads a variable that is
// in neither list.
var hiddenSettings = []string{
	"ENVIRONMENT", "SERVICE_NAME", "PORT", "LOG_LEVEL", "DATABASE_URL", "REDIS_URL", "AUTO_MIGRATE",
	"AUTH_MODE", "JWT_ISSUER", "JWKS_URL", "AUDIENCE", "SERVICE_CLIENT_ID", "SERVICE_CLIENT_SECRET",
	"AUTH_TOKEN_URL", "AUTH_SERVICE_URL", "GATEWAY_API_PREFIX", "SUPPLY_CHAIN_AUDIENCE",
	"KAFKA_CLIENT_ID", "KAFKA_CONSUMER_GROUP", "KAFKA_SUPPLY_CHAIN_TOPIC", "KAFKA_PRODUCTION_TOPIC",
	"KAFKA_QUALITY_TOPIC", "KAFKA_OPERATIONS_TOPIC", "TRUSTED_PROXIES",
	"SCM_DATABASE_URL", "ANCHOR_KEY_ID", "ANCHOR_SIGNING_KEY", "ANCHOR_RPC_URL", "ANCHOR_CONTRACT_ADDRESS",
	"VAULT_ADDR", "VAULT_TOKEN", "VAULT_TRANSIT_MOUNT", "VAULT_TRANSIT_KEY",
}

// SettingsRegistry describes Traceability's settings for IAG Admin
// (GET /api/v1/admin/settings).
func SettingsRegistry(c *config.Config) *settings.Registry {
	return settings.New("iag-traceability",
		// Public QR pages
		settings.Setting{
			Key: "PUBLIC_PRECISE_GEO", Group: "Public QR pages", Kind: settings.Bool, Default: "false",
			Label:       "Show exact farm locations on public QR pages",
			Description: "Off: locations shown to anyone who scans a QR code are rounded to about 1 km to protect smallholder privacy.",
			Critical:    true,
			Current:     func() any { return c.PublicPreciseGeo },
		},
		settings.Setting{
			Key: "STORY_PLACEHOLDER_JOURNEY", Group: "Public QR pages", Kind: settings.Bool, Default: "on outside production",
			Label:       "Show a sample journey when a lot has no recorded steps",
			Description: "On: a placeholder story is shown for a lot without events. Off by default in production.",
			Current:     func() any { return c.StoryPlaceholderJourney },
		},
		settings.Setting{
			Key: "PUBLIC_RATE_LIMIT", Group: "Public QR pages", Kind: settings.Decimal, Default: "60",
			Label:   "Public page requests allowed per minute from one visitor",
			Current: func() any { return c.PublicRateLimitPerMin },
		},
		settings.Setting{
			Key: "PUBLIC_RATE_BURST", Group: "Public QR pages", Kind: settings.Int, Default: "10",
			Label:   "Public page requests allowed in a short burst",
			Current: func() any { return c.PublicRateBurst },
		},
		settings.Setting{
			Key: "CACHE_TTL", Group: "Public QR pages", Kind: settings.Duration, Default: "5m",
			Label:       "Keep a public page's data for",
			Description: "How long a scanned page is served from memory before it is rebuilt.",
			Current:     func() any { return c.CacheTTL },
		},
		settings.Setting{
			Key: "PUBLIC_TRACE_BASE_URL", Group: "Public QR pages", Kind: settings.Address, Default: "http://localhost:8080/api/v1/traceability/public/q",
			Label:       "Address printed inside QR codes",
			Description: "Where a phone is sent after scanning. Left on localhost, printed QR codes lead nowhere.",
			Current:     func() any { return c.PublicTraceBaseURL },
		},

		// Custody record
		settings.Setting{
			Key: "CHAIN_ENABLED", Group: "Custody record", Kind: settings.Bool, Default: "false",
			Label:       "Keep a tamper-evident record of custody events",
			Description: "On: batch events are also written to a hash-linked chain that can be verified later. Off: events are stored without the chain.",
			Current:     func() any { return c.ChainEnabled },
		},
		settings.Setting{
			Key: "ANCHOR_ENABLED", Group: "Custody record", Kind: settings.Bool, Default: "false",
			Label:       "Notarize the custody record",
			Description: "On: signed anchors can be created for blocks of the chain, and the background job can create them.",
			Current:     func() any { return c.AnchorEnabled },
		},
		settings.Setting{
			Key: "ANCHOR_INTERVAL", Group: "Custody record", Kind: settings.Duration, Default: "0s",
			Label:       "Notarize new blocks every",
			Description: "0: nothing is notarized automatically; anchors are created by hand only.",
			Current:     func() any { return c.AnchorInterval },
		},
		settings.Setting{
			Key: "ANCHOR_SIGNING_ALGO", Group: "Custody record", Kind: settings.Choice, Choices: []string{"none", "hmac-sha256", "ed25519", "vault-transit"}, Default: "none",
			Label:   "How anchors are signed",
			Current: func() any { return c.AnchorSigningAlgo },
		},
		settings.Setting{
			Key: "ANCHOR_PROVIDER", Group: "Custody record", Kind: settings.Choice, Choices: []string{"none", "polygon"}, Default: "none",
			Label:       "Public ledger anchors are also published to",
			Description: "none: anchors stay inside IAG.",
			Current:     func() any { return c.AnchorProvider },
		},

		// Supply chain link
		settings.Setting{
			Key: "SCM_SYNC_ENABLED", Group: "Supply chain", Kind: settings.Bool, Default: "false",
			Label:       "Copy custody events from Supply chain",
			Description: "On: a background job copies Supply chain's trace events and lot QR codes into Traceability.",
			ConnectsTo:  "traceability",
			Current:     func() any { return c.SCMSyncEnabled },
		},
		settings.Setting{
			Key: "SCM_SYNC_INTERVAL", Group: "Supply chain", Kind: settings.Duration, Default: "60s",
			Label:      "Check Supply chain for new events every",
			ConnectsTo: "traceability",
			Current:    func() any { return c.SCMSyncInterval },
		},
		settings.Setting{
			Key: "SCM_SYNC_SAME_DB", Group: "Supply chain", Kind: settings.Bool, Default: "on unless a separate Supply chain database is set",
			Label:       "Supply chain shares Traceability's database",
			Description: "On: read Supply chain's tables directly. Off: read them from a separate database.",
			ConnectsTo:  "traceability",
			Current:     func() any { return c.SCMSyncSameDB },
		},

		// Alerts
		settings.Setting{
			Key: "NOTIFY_DEFAULT_RECIPIENT", Group: "Alerts", Kind: settings.Text,
			Label:       "Send alerts to",
			Description: "Unset: alerts are dropped.",
			Current:     func() any { return notify.DefaultRecipient() },
		},

		// Connections
		settings.Setting{
			Key: "SUPPLY_CHAIN_BASE_URL", Group: "Connections", Kind: settings.Address, Default: "http://127.0.0.1:4007", ConnectsTo: "traceability",
			Label: "Supply chain address", Current: func() any { return c.SupplyChainBaseURL },
		},
		settings.Setting{
			Key: "PUBLIC_API_URL", Group: "Connections", Kind: settings.Address, Default: "http://localhost:8080",
			Label: "This service's public address", Current: func() any { return c.PublicAPIURL },
		},
		settings.Setting{
			Key: "KAFKA_BROKERS", Group: "Connections", Kind: settings.Address,
			Label:       "Event bus",
			Description: "Unset: Traceability does not listen for events from other tools.",
			Current:     func() any { return c.KafkaBrokers },
		},
		settings.Setting{
			Key: "CORS_ALLOWED_ORIGINS", Group: "Connections", Kind: settings.List,
			Label:       "Web apps allowed to call Traceability",
			Description: "Also read from CORS_ALLOW_ORIGIN, CORS_ORIGIN, ALLOWED_ORIGINS and CORS_ORIGINS.",
			Current:     func() any { return c.CORSOrigins },
		},
	)
}
