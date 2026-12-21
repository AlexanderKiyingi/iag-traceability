package story

import (
	"strings"
	"testing"
)

// The public page must not claim full EPCIS 2.0 or EUDR conformance until the
// export (T6) and the deforestation check (T1) exist.
func TestPublicStandardsMakeNoFullClaims(t *testing.T) {
	for _, s := range PublicStandards() {
		if s == "GS1 EPCIS 2.0" || s == "EU Reg. 2023/1115" {
			t.Fatalf("unqualified claim %q on the public story", s)
		}
	}
	got := PublicStandards()
	got[0] = "changed"
	if strings.Contains(strings.Join(PublicStandards(), ","), "changed") {
		t.Fatal("PublicStandards must return a copy")
	}
}
