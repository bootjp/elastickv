package encryption

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	pkgerrors "github.com/cockroachdb/errors"
)

// sidecarFileMode is the umask-respecting file mode used for both the
// keys.json file and the keys.json.tmp intermediate. 0o600 means the
// wrapped DEK material is readable only by the elastickv process owner;
// the unwrapped DEK never appears on disk regardless.
const sidecarFileMode = 0o600

// SidecarVersion is the current wire version written by
// WriteSidecar. Versions 1 (pre-6D-4) and 2 (6D-4 and later) are
// readable. Future versions extend the layout via additive JSON
// fields plus a bump here; mismatched versions are rejected at
// read time so an older binary cannot silently drop fields it
// does not understand.
//
// Version 2 adds storage_envelope_cutover_index (6D-4 §6.4). The
// upgrade path is automatic: a post-6D-4 binary reads a version-1
// sidecar with the new field defaulting to 0, then writes
// version 2 on the next sidecar mutation (WriteSidecar overrides
// the in-struct Version with SidecarVersion). A subsequent
// downgrade to a pre-6D-4 binary then refuses to boot because
// that binary only accepts version 1 — preventing the silent
// field-drop that the design doc §6.4 warns about (gemini
// medium #2 on PR804).
const SidecarVersion = 2

// MinReadableSidecarVersion is the oldest wire version ReadSidecar
// accepts. Set to 1 so a freshly-upgraded post-6D-4 node can read
// the legacy pre-6D-4 sidecar that an in-place upgrade leaves on
// disk; the very next WriteSidecar transitions it to
// SidecarVersion. A future major version bump would raise this
// constant to drop legacy-read support.
const MinReadableSidecarVersion = 1

// SidecarFilename is the standard filename inside <dataDir>/encryption/.
const SidecarFilename = "keys.json"

// SidecarTmpFilename is the filename used for the §5.1 crash-durable write
// protocol's intermediate write.
const SidecarTmpFilename = SidecarFilename + ".tmp"

// SidecarPurposeStorage / SidecarPurposeRaft are the only purposes the
// reader recognises. Stage 6 may add more.
const (
	SidecarPurposeStorage = "storage"
	SidecarPurposeRaft    = "raft"
)

// Sidecar is the parsed §5.1 keys.json layout.
//
// All fields persisted under the §5.1 illustrative JSON are represented
// here. Fields not yet present in the design (Stage 9 audit log, etc.)
// are omitted; they will be added as additive fields when the relevant
// stage ships.
type Sidecar struct {
	Version          int    `json:"version"`
	RaftAppliedIndex uint64 `json:"raft_applied_index"`
	// StorageEnvelopeActive flips to true exactly once, when the
	// `RotateSubEnableStorageEnvelope` (§2.2 / §7) cutover entry
	// applies. Pre-cutover storage Puts write cleartext; post-cutover
	// Puts wrap values in the §4.1 envelope. The flip and the
	// cutover index below are written inside a single
	// crash-durable `WriteSidecar` fsync (§6.4 atomicity).
	StorageEnvelopeActive bool `json:"storage_envelope_active"`
	// StorageEnvelopeCutoverIndex is the Raft index at which the
	// cutover entry applied. Set once by the first cutover apply
	// (§6.4) and never overwritten by later encryption entries; the
	// §3.2 idempotent-retry RPC path uses it as a stable
	// applied_index across arbitrary subsequent Raft activity. A
	// zero value with `StorageEnvelopeActive == false` is the
	// pre-cutover baseline.
	StorageEnvelopeCutoverIndex uint64     `json:"storage_envelope_cutover_index"`
	RaftEnvelopeCutoverIndex    uint64     `json:"raft_envelope_cutover_index"`
	Active                      ActiveKeys `json:"active"`
	// Keys is keyed by the decimal string form of key_id (per §5.1's
	// "JSON object keys must be strings, but the on-disk envelope and
	// the in-memory keystore always work in the binary uint32 form").
	Keys map[string]SidecarKey `json:"keys"`
}

// ActiveKeys holds the active key_id per envelope purpose. A zero
// value (== ReservedKeyID) means "not bootstrapped" per §5.1.
type ActiveKeys struct {
	Storage uint32 `json:"storage"`
	Raft    uint32 `json:"raft"`
}

// SidecarKey holds the metadata for a single wrapped DEK.
//
// Wrapped is the KEK-wrapped DEK bytes (encoding/json base64-encodes
// []byte automatically). Created is an ISO-8601 timestamp string;
// the package keeps it as a plain string rather than time.Time so a
// future timezone-format addition does not break older readers.
// LocalEpoch is consumed by the §4.1 nonce construction.
type SidecarKey struct {
	Purpose    string `json:"purpose"`
	Wrapped    []byte `json:"wrapped"`
	Created    string `json:"created"`
	LocalEpoch uint16 `json:"local_epoch"`
}

// Errors returned by sidecar I/O.
var (
	// ErrSidecarVersion indicates ReadSidecar saw a wire version this
	// build does not know how to parse. Use the message and the offending
	// version to decide whether to upgrade the binary or fall back.
	ErrSidecarVersion = errors.New("encryption: unsupported sidecar version")

	// ErrSidecarPurpose indicates a Sidecar.Keys entry has a "purpose"
	// field outside the recognised set ({"storage","raft"}). The reader
	// fails closed rather than silently treating an unknown purpose as a
	// known one — a typo'd or future-version sidecar must be the
	// operator's explicit upgrade decision.
	ErrSidecarPurpose = errors.New("encryption: unsupported sidecar key purpose")

	// ErrSidecarKeyIDFormat indicates a Sidecar.Keys map key was not a
	// decimal uint32 string per §5.1.
	ErrSidecarKeyIDFormat = errors.New("encryption: sidecar key_id is not a decimal uint32")

	// ErrSidecarReservedKeyID indicates a Sidecar.Keys map carries
	// key_id 0, which §5.1 reserves as the "not bootstrapped" sentinel.
	// On-disk presence of 0 in the keys map is malformed input.
	ErrSidecarReservedKeyID = errors.New("encryption: sidecar key_id 0 is reserved")
)

// ReadSidecar parses the keys.json file at path. It validates the wire
// version, the per-key purpose, and the decimal-uint32 form of every
// keys-map entry, and rejects malformed sidecars with typed errors.
//
// ReadSidecar does NOT KEK-unwrap the DEK bytes — it just hands the
// caller a parsed struct. Wrapping is the kek.Wrapper's job at a
// higher layer.
func ReadSidecar(path string) (*Sidecar, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // path comes from operator config, not user input
	if err != nil {
		return nil, pkgerrors.Wrapf(err, "encryption: read sidecar %q", path)
	}
	var sc Sidecar
	if err := json.Unmarshal(raw, &sc); err != nil {
		return nil, pkgerrors.Wrapf(err, "encryption: parse sidecar %q", path)
	}
	if sc.Version < MinReadableSidecarVersion || sc.Version > SidecarVersion {
		return nil, pkgerrors.Wrapf(ErrSidecarVersion,
			"got version %d, want %d..%d (path=%q)",
			sc.Version, MinReadableSidecarVersion, SidecarVersion, path)
	}
	if err := validateSidecar(&sc); err != nil {
		return nil, pkgerrors.Wrapf(err, "encryption: validate sidecar %q", path)
	}
	return &sc, nil
}

// validateSidecar enforces the constraints ReadSidecar applies after
// successful JSON unmarshal. Same predicate is run by WriteSidecar
// before the on-disk write so a malformed sidecar cannot land on disk
// via this package.
func validateSidecar(sc *Sidecar) error {
	for idStr, k := range sc.Keys {
		if err := validateSidecarKey(idStr, k); err != nil {
			return err
		}
	}
	// Active.Storage / Active.Raft, when non-zero, must reference an
	// entry that actually exists in Keys AND whose Purpose matches the
	// slot. Rotation and bootstrap paths always write the wrapped DEK
	// and the Active pointer together with consistent purpose; an
	// Active id pointing at a missing or wrong-purpose entry is
	// malformed input that would route the wrong DEK into a
	// purpose-specific encryption path after restart.
	if err := requireActiveKey(sc, SidecarPurposeStorage, sc.Active.Storage); err != nil {
		return err
	}
	if err := requireActiveKey(sc, SidecarPurposeRaft, sc.Active.Raft); err != nil {
		return err
	}
	return nil
}

func requireActiveKey(sc *Sidecar, purpose string, id uint32) error {
	if id == ReservedKeyID {
		return nil // not bootstrapped for this purpose; nothing to check
	}
	idStr := strconv.FormatUint(uint64(id), 10)
	k, ok := sc.Keys[idStr]
	if !ok {
		return pkgerrors.Wrapf(ErrSidecarActiveKeyMissing,
			"active.%s=%d not present in keys map", purpose, id)
	}
	if k.Purpose != purpose {
		return pkgerrors.Wrapf(ErrSidecarActivePurposeMismatch,
			"active.%s=%d but keys[%q].purpose=%q", purpose, id, idStr, k.Purpose)
	}
	return nil
}

func validateSidecarKey(idStr string, k SidecarKey) error {
	id, err := strconv.ParseUint(idStr, 10, 32)
	if err != nil {
		return pkgerrors.Wrapf(ErrSidecarKeyIDFormat, "%q: %v", idStr, err)
	}
	if uint32(id) == ReservedKeyID {
		return pkgerrors.Wrapf(ErrSidecarReservedKeyID, "found key_id %s in keys map", idStr)
	}
	switch k.Purpose {
	case SidecarPurposeStorage, SidecarPurposeRaft:
	default:
		return pkgerrors.Wrapf(ErrSidecarPurpose, "key_id=%s purpose=%q", idStr, k.Purpose)
	}
	return nil
}

// WriteSidecar persists sc to path using the §5.1 crash-durable write
// protocol:
//
//  1. Build the new contents in memory (sc.Version is set to
//     SidecarVersion so the caller never has to remember).
//  2. Write to <path>.tmp, then file.Sync().
//  3. os.Rename(<path>.tmp, <path>).
//  4. dir.Sync() on the parent directory so the rename is durable.
//
// Skipping step 2 or 4 is a data-loss-class bug: a power loss between
// the rename and the directory inode flush can roll back keys.json
// while the rotation's Raft entry is already committed, stranding
// ciphertext under a wrap that has effectively disappeared. Per §5.1
// this is treated as a hard precondition, not an optimisation.
//
// The temp file is created with mode 0o600 so a stale tmp left behind
// after a crash is not world-readable.
func WriteSidecar(path string, sc *Sidecar) error {
	return writeSidecar(path, sc, syncDir)
}

func writeSidecar(path string, sc *Sidecar, syncDirectory func(string) error) (retErr error) {
	if sc == nil {
		return pkgerrors.New("encryption: WriteSidecar: sc is nil")
	}
	// Operate on a shallow copy so the caller's Version field (and any
	// other future field WriteSidecar might fill in) is not mutated as
	// a side effect. Sidecar.Keys is a map and is shared by the copy,
	// but validateSidecar / json.Marshal are read-only over it.
	scCopy := *sc
	scCopy.Version = SidecarVersion
	if err := validateSidecar(&scCopy); err != nil {
		return pkgerrors.Wrap(err, "encryption: validate before write")
	}

	data, err := json.MarshalIndent(&scCopy, "", "  ")
	if err != nil {
		return pkgerrors.Wrap(err, "encryption: marshal sidecar")
	}

	dir := filepath.Dir(path)
	tmpPath := filepath.Join(dir, filepath.Base(path)+".tmp")

	// Best-effort cleanup of the tmp file if anything below fails. The
	// defer is registered BEFORE writeTmpAndFsync so a write/fsync
	// failure inside that helper does not leak the .tmp file. On the
	// success path the tmp has already been renamed and os.Remove is
	// a no-op (ENOENT, ignored).
	defer func() {
		if retErr != nil {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := writeTmpAndFsync(tmpPath, data); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return pkgerrors.Wrapf(err, "encryption: rename %q -> %q", tmpPath, path)
	}
	if syncDirectory == nil {
		syncDirectory = syncDir
	}
	if err := syncDirectory(dir); err != nil {
		return err
	}
	return nil
}

// writeTmpAndFsync writes data into tmpPath at sidecarFileMode and
// fsyncs the file before returning. The function is responsible for
// the per-step §5.1 durability sequence; WriteSidecar handles the
// rename and parent-directory fsync that come after.
//
// Security note (PR #722 codex P2): pre-existing tmp files are
// removed before opening, then re-created with O_EXCL so the mode is
// guaranteed to be sidecarFileMode (0o600). Without this, a
// pre-existing tmp file at 0o666 (e.g., from older tooling, manual
// poking, or a crash that left perm bits broader than expected)
// would carry its permissive mode through os.Rename into the
// production keys.json, defeating the wrapped-DEK file-mode
// guarantee documented in §5.1.
//
// Close errors are propagated via the named return: f.Close failing
// after a successful Sync is rare but still reported, so an FD-leak
// or write-back failure is not silently dropped.
func writeTmpAndFsync(tmpPath string, data []byte) (retErr error) {
	// Defence-in-depth: drop any pre-existing tmp before O_EXCL so
	// the new file is created fresh with our mode and ownership.
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return pkgerrors.Wrapf(err, "encryption: remove stale tmp %q", tmpPath)
	}
	f, err := os.OpenFile(tmpPath,
		os.O_WRONLY|os.O_CREATE|os.O_TRUNC|os.O_EXCL, sidecarFileMode)
	if err != nil {
		return pkgerrors.Wrapf(err, "encryption: open %q", tmpPath)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil && retErr == nil {
			retErr = pkgerrors.Wrapf(closeErr, "encryption: close %q", tmpPath)
		}
	}()

	if _, err := f.Write(data); err != nil {
		return pkgerrors.Wrapf(err, "encryption: write %q", tmpPath)
	}
	if err := f.Sync(); err != nil {
		return pkgerrors.Wrapf(err, "encryption: fsync %q", tmpPath)
	}
	return nil
}

// syncDir opens dir read-only and calls fsync on its file descriptor.
//
// On most POSIX filesystems this is what makes os.Rename durable. Some
// environments (NFS, certain FUSE mounts) return an error rather than
// silently treating it as a no-op; per §5.1 the encryption package
// refuses to start on those filesystems. syncDir wraps the underlying
// fsync error with ErrUnsupportedFilesystem so the Stage 5+ startup
// integration can errors.Is-match it without parsing strings.
func syncDir(dir string) error {
	f, err := os.Open(dir) //nolint:gosec // dir comes from operator config
	if err != nil {
		return pkgerrors.Wrapf(err, "encryption: open dir %q", dir)
	}
	defer func() { _ = f.Close() }()
	if err := f.Sync(); err != nil {
		return pkgerrors.Wrapf(
			pkgerrors.WithSecondaryError(ErrUnsupportedFilesystem, err),
			"encryption: fsync dir %q", dir)
	}
	return nil
}

// IsNotExist reports whether err is a "sidecar file does not exist"
// error from ReadSidecar. Provided as a convenience so callers can
// branch on first-boot vs. malformed sidecar without unwrapping the
// fs.PathError manually.
func IsNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist)
}
