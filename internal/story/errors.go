package story

import (
	"errors"
	"strings"
)

var ErrCoARequired = errors.New("COA_REQUIRED")

// ErrComplianceGateUnavailable is returned when SCM publish-gate is configured but unreachable.
var ErrComplianceGateUnavailable = errors.New("COMPLIANCE_GATE_UNAVAILABLE")

// QCHoldError blocks QR publish while any of the lot's batches is on QC hold.
type QCHoldError struct {
	Batches []string
}

func (e *QCHoldError) Error() string {
	return "QC_NOT_RELEASED: on QC hold: " + strings.Join(e.Batches, ", ")
}
