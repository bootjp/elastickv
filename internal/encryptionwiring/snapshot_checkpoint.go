package encryptionwiring

import (
	"bufio"
	"io"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/kv"
	"github.com/cockroachdb/errors"
	etcdraft "go.etcd.io/raft/v3"
)

const maxEncryptionSnapshotGapAttempts = 3

func verifySidecarGapWithSnapshot(engine encryptionGapEngine, sidecarPath string, sc *encryption.Sidecar) error {
	var previousStart uint64
	var scanErr error
	for attempt := range maxEncryptionSnapshotGapAttempts {
		if attempt > 0 {
			fresh, err := encryption.ReadSidecar(sidecarPath)
			if err != nil {
				return errors.Wrap(err, "encryption startup guard: reload sidecar after compaction")
			}
			if fresh.RaftAppliedIndex < sc.RaftAppliedIndex {
				return errors.Wrap(encryption.ErrSidecarBehindRaftLog, "sidecar index regressed during gap verification")
			}
			sc = fresh
		}
		start, err := sidecarGapStartFromSnapshot(engine, sc)
		if err != nil {
			return err
		}
		if scanErr != nil && start <= previousStart {
			return errors.Wrap(scanErr, "encryption startup guard: snapshot proof did not advance")
		}
		scanErr = encryption.GuardSidecarBehindRaftLog(start, engine.AppliedIndex(), engine.EncryptionScanner())
		if !errors.Is(scanErr, etcdraft.ErrCompacted) {
			return errors.Wrap(scanErr, "encryption startup guard: scan retained suffix")
		}
		// Snapshot work can compact the selected generation during the scan.
		// Retry only if a freshly verified witness advances its covered prefix.
		previousStart = start
	}
	return errors.Wrap(scanErr, "encryption startup guard: snapshot compaction retry limit")
}

func sidecarGapStartFromSnapshot(engine encryptionGapEngine, sc *encryption.Sidecar) (uint64, error) {
	start := sc.RaftAppliedIndex
	if start >= engine.AppliedIndex() {
		// Engine restore already validated the installed snapshot. No
		// compacted gap needs a witness, so do not repeat its full CRC scan.
		return start, nil
	}
	payload, index, err := openEncryptionHeader(engine)
	if err != nil {
		return 0, errors.Wrap(err, "encryption startup guard: verify snapshot checkpoint")
	}
	if payload == nil {
		return start, nil
	}
	defer payload.Close()
	if index <= start {
		return start, nil
	}
	if index > engine.AppliedIndex() {
		return 0, errors.Wrap(encryption.ErrSidecarBehindRaftLog, "snapshot checkpoint exceeds applied index")
	}
	return verifySidecarSnapshotCheckpoint(payload, index, sc)
}

func openEncryptionHeader(engine encryptionGapEngine) (io.ReadCloser, uint64, error) {
	if source, ok := engine.(interface {
		EncryptionSnapshotHeader() (io.ReadCloser, uint64, error)
	}); ok {
		reader, index, err := source.EncryptionSnapshotHeader()
		return reader, index, errors.WithStack(err)
	}
	if source, ok := engine.(interface {
		EncryptionSnapshot() (io.ReadCloser, uint64, error)
	}); ok {
		reader, index, err := source.EncryptionSnapshot()
		return reader, index, errors.WithStack(err)
	}
	return nil, 0, nil
}

func verifySidecarSnapshotCheckpoint(payload io.Reader, index uint64, sc *encryption.Sidecar) (uint64, error) {
	_, cutover, checkpoint, err := kv.ReadSnapshotHeaderWithCheckpoint(bufio.NewReader(payload))
	if err != nil {
		return 0, errors.Wrap(err, "encryption startup guard: read snapshot checkpoint")
	}
	if checkpoint.Index == 0 {
		// Old snapshots carry no proof about encryption changes in the
		// compacted prefix. Keep the original complete-scan requirement.
		return sc.RaftAppliedIndex, nil
	}
	want, err := encryption.SidecarCheckpoint(sc)
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if checkpoint.Index > index || checkpoint != want || cutover != sc.RaftEnvelopeCutoverIndex {
		return 0, errors.Wrap(encryption.ErrSidecarBehindRaftLog, "snapshot checkpoint disagrees with sidecar")
	}
	return index, nil
}
