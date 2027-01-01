package scmsync

import (
	"strings"
	"testing"
)

func TestJudge(t *testing.T) {
	s := &Syncer{}
	if bad, _ := s.judge(Health{ConsecutiveFailures: 2, LagSeconds: 60}); bad {
		t.Fatal("2 failures and 1 min lag should be healthy")
	}
	if bad, why := s.judge(Health{ConsecutiveFailures: 3, LastError: "boom"}); !bad || !strings.Contains(why, "boom") {
		t.Fatalf("3 failures should alert, got %v %q", bad, why)
	}
	if bad, why := s.judge(Health{LagSeconds: 16 * 60}); !bad || !strings.Contains(why, "behind") {
		t.Fatalf("16 min lag should alert, got %v %q", bad, why)
	}
	s.FailAlert, s.LagAlert = 1, 0
	if bad, _ := s.judge(Health{ConsecutiveFailures: 1}); !bad {
		t.Fatal("custom FailAlert ignored")
	}
}
