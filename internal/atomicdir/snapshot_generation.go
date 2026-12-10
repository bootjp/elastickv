package atomicdir

// SnapshotGenerationFile is local recovery metadata. It is kept beside the FSM
// files and is never included in the replicated snapshot payload.
const SnapshotGenerationFile = "ELASTICKV-RAFT-SNAPSHOT-GENERATION"

// SnapshotGenerationSwapDir retains the other FSM directory until the Raft
// recovery owner durablely verifies and publishes the selected generation.
const SnapshotGenerationSwapDir = ".mvcc-fsm-exchange"
