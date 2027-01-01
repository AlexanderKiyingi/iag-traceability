package scmsync

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"
)

// Default alert thresholds for the SCM copy (traceability gaps plan, T8).
const (
	defaultLagAlert  = 15 * time.Minute
	defaultFailAlert = 3
)

// Health is how far behind SCM this replica's copy is. Only the replica that
// holds the sync lock updates it; on the others LastRunAt stays empty.
type Health struct {
	LastRunAt           *time.Time `json:"last_run_at"`
	LastOKAt            *time.Time `json:"last_ok_at"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	LastError           string     `json:"last_error"`
	// NewestSCMEventAt is the newest created_at in SCM's public.trace_events;
	// CopiedUpTo is the copy's mark. LagSeconds is the gap between them, so a
	// quiet SCM with nothing new reads 0, not the time since its last event.
	NewestSCMEventAt *time.Time `json:"newest_scm_event_at"`
	CopiedUpTo       *time.Time `json:"copied_up_to"`
	LagSeconds       float64    `json:"lag_seconds"`
	Unhealthy        bool       `json:"unhealthy"`
	Reason           string     `json:"reason,omitempty"`
}

// Health returns a copy of the latest health reading.
func (s *Syncer) Health() Health {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.health
}

// recordTick updates Health after a tick this replica ran, and raises the
// alert when the copy has failed FailAlert ticks in a row or is LagAlert
// behind. The alert hook throttles repeats itself.
func (s *Syncer) recordTick(ctx context.Context, tickErr error) {
	now := time.Now().UTC()
	newest, mark, lagErr := s.lag(ctx)

	s.mu.Lock()
	h := s.health
	h.LastRunAt = &now
	if tickErr != nil {
		h.ConsecutiveFailures++
		h.LastError = tickErr.Error()
	} else {
		h.ConsecutiveFailures = 0
		h.LastError = ""
		h.LastOKAt = &now
	}
	if lagErr == nil {
		h.NewestSCMEventAt, h.CopiedUpTo = newest, mark
		h.LagSeconds = 0
		if newest != nil && (mark == nil || newest.After(*mark)) {
			from := time.Time{}
			if mark != nil {
				from = *mark
			}
			h.LagSeconds = newest.Sub(from).Seconds()
		}
	}
	h.Unhealthy, h.Reason = s.judge(h)
	s.health = h
	alert := s.Alert
	s.mu.Unlock()

	if lagErr != nil {
		log.Printf("[scm-sync] lag check failed: %v", lagErr)
	}
	if h.Unhealthy {
		log.Printf("[scm-sync] UNHEALTHY: %s", h.Reason)
		if alert != nil {
			alert(ctx, "Traceability is not keeping up with SCM",
				"The copy of SCM's custody events into iag-traceability is unhealthy: "+h.Reason+
					". Lot stories and the custody chain miss SCM events until it recovers. "+
					"See GET /api/v1/admin/monitoring/summary (scm_sync) and the [scm-sync] log lines.")
		}
	}
}

func (s *Syncer) judge(h Health) (bool, string) {
	failAlert := s.FailAlert
	if failAlert <= 0 {
		failAlert = defaultFailAlert
	}
	lagAlert := s.LagAlert
	if lagAlert <= 0 {
		lagAlert = defaultLagAlert
	}
	if h.ConsecutiveFailures >= failAlert {
		return true, fmt.Sprintf("%d ticks in a row failed (last: %s)", h.ConsecutiveFailures, h.LastError)
	}
	if lag := time.Duration(h.LagSeconds * float64(time.Second)); lag > lagAlert {
		return true, fmt.Sprintf("%s behind SCM (alert above %s)", lag.Round(time.Second), lagAlert)
	}
	return false, ""
}

// lag reads SCM's newest event time and this copy's mark.
func (s *Syncer) lag(ctx context.Context) (newest, mark *time.Time, err error) {
	if s.Source == nil {
		return nil, nil, errors.New("no source pool")
	}
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.Source.QueryRow(qctx, `SELECT max(created_at) FROM public.trace_events`).Scan(&newest); err != nil {
		return nil, nil, fmt.Errorf("read newest SCM event: %w", err)
	}
	m, ok, err := s.loadMark(qctx)
	if err != nil {
		return nil, nil, err
	}
	if ok {
		mark = &m.createdAt
	}
	return newest, mark, nil
}
