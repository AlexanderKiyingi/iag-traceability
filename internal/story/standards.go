package story

// publicStandards is the standards list printed on the public QR story. It is
// read by shoppers and buyers, so it may only claim what the service does
// today. Kept in one place: the story projection and the public payload both
// read it, and so does SCM's copy (internal/traceability/engine/story.go in
// IAG_SCM_backend), which must stay in step.
//
//   - EPCIS: our events use EPCIS event classes, but there is no GS1 identity
//     and no EPCIS 2.0 export, so the claim is "aligned" until that export
//     ships (traceability gaps plan, T6).
//   - EUDR: plots carry GPS and, over 4 ha, a boundary, and QR publish is
//     blocked without them; there is no deforestation check yet, so the claim
//     is geolocation only until it ships (plan, T1).
var publicStandards = []string{
	"ISO 22005:2007",
	"GS1 EPCIS 2.0 (aligned)",
	"EU Reg. 2023/1115 (geolocation)",
	"SCA Protocol",
}

// PublicStandards returns a copy, so no caller can change the shared list.
func PublicStandards() []string {
	return append([]string(nil), publicStandards...)
}
