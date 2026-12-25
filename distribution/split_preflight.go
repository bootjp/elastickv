package distribution

import (
	"bytes"
	"slices"

	"github.com/cockroachdb/errors"
)

const splitTransferPreflightVersion = uint32(1)

// SplitPreflightPlan binds the durable scan to the export families for this range.
type SplitPreflightPlan struct {
	splitKey, routeEnd []byte
	brackets           []MigrationBracket
}

func PlanSplitPreflight(splitKey, routeEnd []byte) (SplitPreflightPlan, error) {
	brackets, err := PlanExportBrackets(splitKey, routeEnd)
	if err != nil {
		return SplitPreflightPlan{}, err
	}
	return SplitPreflightPlan{splitKey: CloneBytes(splitKey), routeEnd: CloneBytes(routeEnd), brackets: brackets}, nil
}

// Initialize starts a scan strictly after the source's last commit.
func (plan SplitPreflightPlan) Initialize(job SplitJob, timestamp, lastCommit uint64) (SplitJob, error) {
	if job.TransferPreflightVersion != 0 || !plan.matches(job) {
		return SplitJob{}, errors.New("invalid migration preflight initialization")
	}
	if timestamp <= lastCommit {
		return SplitJob{}, errors.New("invalid migration preflight timestamp")
	}
	next := CloneSplitJob(job)
	next.TransferPreflightVersion = splitTransferPreflightVersion
	next.TransferPreflightTS = timestamp
	next.TransferPreflightProgress = SplitJobBracketProgressForPlan(plan.brackets, SplitJobExportPhaseBackfill)
	next.TransferPreflightDone = false
	return next, nil
}

func (plan SplitPreflightPlan) matches(job SplitJob) bool {
	return len(plan.brackets) > 0 && bytes.Equal(job.SplitKey, plan.splitKey)
}

func (plan SplitPreflightPlan) hasCompletePlan(job SplitJob) bool {
	return plan.matches(job) && job.TransferPreflightVersion == splitTransferPreflightVersion &&
		job.TransferPreflightTS != 0 && len(job.TransferPreflightProgress) == len(plan.brackets)
}

func (plan SplitPreflightPlan) validate(job SplitJob) error {
	brackets := plan.brackets
	if !plan.hasCompletePlan(job) {
		return errors.New("migration preflight lacks a complete versioned plan")
	}
	for index, progress := range job.TransferPreflightProgress {
		bracket := brackets[index]
		if progress.BracketID != bracket.BracketID || progress.Family != bracket.Family ||
			progress.ExportPhase != SplitJobExportPhaseBackfill || (job.TransferPreflightDone && !progress.Done) {
			return errors.New("migration preflight plan or completion witness does not match")
		}
	}
	return nil
}

// SplitPreflightScan owns tentative progress until the adapter persists a checkpoint.
type SplitPreflightScan struct {
	plan  SplitPreflightPlan
	next  SplitJob
	index int
}

// Resume validates the persisted plan before trusting even a completion witness.
func (plan SplitPreflightPlan) Resume(job SplitJob) (*SplitPreflightScan, error) {
	if err := plan.validate(job); err != nil {
		return nil, err
	}
	return &SplitPreflightScan{plan: plan, next: CloneSplitJob(job)}, nil
}

// SplitPreflightPage describes one export. Its byte slices are read-only.
type SplitPreflightPage struct {
	Bracket              MigrationBracket
	Cursor               []byte
	RouteStart, RouteEnd []byte
	MaxCommitTS          uint64
}

// Next selects the next unfinished family. Completion is recorded only on
// the step after the last page, preserving the runner's per-tick budget.
func (scan *SplitPreflightScan) Next() (SplitPreflightPage, bool) {
	progress := scan.next.TransferPreflightProgress
	for scan.index < len(progress) && progress[scan.index].Done {
		scan.index++
	}
	if scan.index == len(progress) {
		scan.next.TransferPreflightDone = true
		return SplitPreflightPage{}, false
	}
	return SplitPreflightPage{
		Bracket: scan.plan.brackets[scan.index], Cursor: progress[scan.index].Cursor,
		RouteStart: scan.plan.splitKey, RouteEnd: scan.plan.routeEnd, MaxCommitTS: scan.next.TransferPreflightTS,
	}, true
}

// Accept advances one page of the current family.
func (scan *SplitPreflightScan) Accept(cursor []byte, done bool, rows uint64) error {
	if scan.index >= len(scan.next.TransferPreflightProgress) || scan.next.TransferPreflightProgress[scan.index].Done {
		return errors.New("migration preflight has no pending page")
	}
	progress := &scan.next.TransferPreflightProgress[scan.index]
	if !done && (len(cursor) == 0 || bytes.Equal(progress.Cursor, cursor)) {
		return errors.New("migration preflight cursor did not progress")
	}
	if done {
		progress.Cursor = nil
	} else {
		progress.Cursor = CloneBytes(cursor)
	}
	progress.Done = done
	progress.AcceptedRows += rows
	return nil
}

// Restart resets a stale cursor without losing the count of accepted rows.
func (scan *SplitPreflightScan) Restart() bool {
	if scan.index >= len(scan.next.TransferPreflightProgress) {
		return false
	}
	progress := &scan.next.TransferPreflightProgress[scan.index]
	if progress.Done || len(progress.Cursor) == 0 {
		return false
	}
	progress.Cursor = nil
	return true
}

func (scan *SplitPreflightScan) Done() bool { return scan.next.TransferPreflightDone }

// Checkpoint returns a snapshot independent of further scan progress.
func (scan *SplitPreflightScan) Checkpoint() SplitJob { return CloneSplitJob(scan.next) }

// PreflightAdvanced reports progress within the same durable scan.
func (current SplitJob) PreflightAdvanced(previous SplitJob) bool {
	if current.JobID != previous.JobID || current.Phase != previous.Phase {
		return false
	}
	if current.TransferPreflightVersion != splitTransferPreflightVersion || current.TransferPreflightTS == 0 {
		return false
	}
	if previous.TransferPreflightVersion == 0 {
		return true
	}
	if previous.TransferPreflightVersion != current.TransferPreflightVersion || previous.TransferPreflightTS != current.TransferPreflightTS {
		return false
	}
	return !slices.EqualFunc(previous.TransferPreflightProgress, current.TransferPreflightProgress, splitPreflightProgressEqual)
}

// PreflightIncomplete reports whether this phase still needs a completion witness.
func (job SplitJob) PreflightIncomplete() bool {
	return !job.TransferPreflightDone && (job.Phase == SplitJobPhaseFence || job.Phase == SplitJobPhaseDeltaCopy)
}

func splitPreflightProgressEqual(a, b SplitJobBracketProgress) bool {
	return a.BracketID == b.BracketID && a.Family == b.Family && a.ExportPhase == b.ExportPhase && a.Done == b.Done && a.AcceptedRows == b.AcceptedRows && a.ScannedBytes == b.ScannedBytes && a.LastAckedBatchSeq == b.LastAckedBatchSeq && bytes.Equal(a.Cursor, b.Cursor)
}
