package story

import (
	"context"
	"errors"
	"strings"

	"iag-traceability/backend/internal/store"
)

// ValidateLotPublish blocks QR publish using SCM compliance gate when configured,
// then refuses a lot with any batch on QC hold. SCM's gate looks at its own
// batch stage and lab grade; only this service hears QC's hold and release
// decisions, so the hold check is made here.
func ValidateLotPublish(ctx context.Context, st *store.Store, lotBusinessID string) error {
	if scmFetcher != nil && scmFetcher.Enabled() {
		if err := scmFetcher.ValidateLotPublish(ctx, lotBusinessID); err != nil {
			if isSCMTransportError(err) {
				return ErrComplianceGateUnavailable
			}
			return err
		}
		lot, err := scmFetcher.GetExportLot(ctx, lotBusinessID)
		if err != nil {
			// The gate just answered, so this is a passing fault; refusing is
			// the safe side, and the caller reports it as unavailable.
			return ErrComplianceGateUnavailable
		}
		return checkQCHold(ctx, st, lotBusinessID, lot.BatchIDs)
	}
	hasCoA, err := st.LotHasCOA(ctx, lotBusinessID)
	if err != nil {
		return err
	}
	if !hasCoA {
		return ErrCoARequired
	}
	return checkQCHold(ctx, st, lotBusinessID, nil)
}

func checkQCHold(ctx context.Context, st *store.Store, lotBusinessID string, batchIDs []string) error {
	held, err := st.BatchesOnQCHold(ctx, lotBusinessID, batchIDs)
	if err != nil {
		return err
	}
	if len(held) > 0 {
		return &QCHoldError{Batches: held}
	}
	return nil
}

func isSCMTransportError(err error) bool {
	if err == nil {
		return false
	}
	// A context deadline/cancellation is a transport problem (slow/unreachable
	// SCM), not a compliance verdict. errors.Is catches the wrapped sentinels
	// reliably, where substring matching on "timeout" would miss
	// "context deadline exceeded" and wrongly report COMPLIANCE_FAILED.
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "deadline exceeded") ||
		strings.Contains(msg, "no such host") ||
		strings.Contains(msg, "scm 5") ||
		strings.Contains(msg, "scm 502") ||
		strings.Contains(msg, "scm 503")
}
