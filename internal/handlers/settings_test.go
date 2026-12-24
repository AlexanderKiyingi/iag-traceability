package handlers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"testing"

	"github.com/alvor-technologies/iag-platform-go/settings"

	"iag-traceability/backend/internal/config"
)

// Every variable the service reads is either listed on IAG Admin's
// Traceability page or deliberately hidden. A new variable in config.go or
// the alert publisher fails this test until it is declared in settings.go.
func TestEverySettingIsDeclaredOrHidden(t *testing.T) {
	declared := map[string]bool{}
	for _, k := range SettingsRegistry(&config.Config{}).Keys() {
		declared[k] = true
	}
	for _, k := range hiddenSettings {
		if declared[k] {
			t.Errorf("%s is both declared and hidden", k)
		}
		declared[k] = true
	}
	re := regexp.MustCompile(`(?:os\.Getenv|os\.LookupEnv|[gG]et[eE]nv\w*)\("([A-Z][A-Z0-9_]+)"`)
	for _, f := range []string{"../config/config.go", "../notify/publisher.go"} {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range re.FindAllSubmatch(src, -1) {
			if !declared[string(m[1])] {
				t.Errorf("%s reads %s, which is neither declared in settings.go nor in hiddenSettings", f, m[1])
			}
		}
	}
}

func TestSettingsReportHidesSecrets(t *testing.T) {
	t.Setenv("ANCHOR_SIGNING_KEY", "very-secret-anchor")
	t.Setenv("PUBLIC_API_URL", "https://u:p@api.example.com?token=very-secret-q")
	c := &config.Config{
		AnchorSigningKey: "very-secret-anchor", VaultToken: "very-secret-vault", ServiceClientSecret: "very-secret-svc",
		PublicAPIURL: os.Getenv("PUBLIC_API_URL"), PublicPreciseGeo: true,
	}
	w := httptest.NewRecorder()
	SettingsRegistry(c).Handler()(w, httptest.NewRequest(http.MethodGet, "/api/v1/admin/settings", nil))
	var rep settings.Report
	if err := json.Unmarshal(w.Body.Bytes(), &rep); err != nil {
		t.Fatal(err)
	}
	if regexp.MustCompile(`very-secret|u:p@`).MatchString(w.Body.String()) {
		t.Fatalf("report leaks a secret: %s", w.Body.String())
	}
	seen := 0
	for _, v := range rep.Settings {
		switch v.Key {
		case "PUBLIC_PRECISE_GEO":
			seen++
			if v.Value != true || !v.Critical {
				t.Fatalf("%+v", v)
			}
		case "PUBLIC_API_URL":
			seen++
			if v.Value != "https://api.example.com" || v.Source != "deployment" {
				t.Fatalf("%+v", v)
			}
		}
	}
	if seen != 2 {
		t.Fatalf("expected 2 checked settings, saw %d", seen)
	}
}
