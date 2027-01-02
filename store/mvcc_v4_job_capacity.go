package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

const (
	v4IsolatedBudgetKey   = v4ControlBudgetKey + "/isolated-v1"
	v4JobBudgetPrefix     = v4ControlBudgetKey + "/job-v1/"
	v4JobBudgetSize       = 32 + 3*v4SequenceBytes
	v4JobAllowancePrefix  = v4ControlBudgetKey + "/allowance-v1/"
	v4MaxReservedBrackets = 64
)

const v4JobCapacityV2 uint64 = 1 << 63

var errV4StoredCapacity = errors.New("invalid persisted V4 capacity")

// V4ControlCapacity measures logical control records and their encoded key,
// value, and framing bytes. Generation rows use their existing quota.
type V4ControlCapacity struct{ Records, Bytes int64 }

// V4BracketCapacity assigns credit in ascending bracket order. Bracket
// credits are independent so a stream cannot spend a sibling's allowance.
type V4BracketCapacity struct {
	Bracket, MaxPages uint64
	Control           V4ControlCapacity
}

type v4JobCapacity struct {
	plan     [32]byte
	balance  V4ControlCapacity
	maxPages uint64
	v2       bool
}

func v4JobBudgetKey(job, bracket uint64) []byte {
	key := binary.BigEndian.AppendUint64([]byte(v4JobBudgetPrefix), job)
	return binary.BigEndian.AppendUint64(key, bracket)
}

func readV4JobCapacity(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64) (v4JobCapacity, error) {
	raw, err := readV4Metadata(ctx, st, v4JobBudgetKey(job, bracket))
	if err != nil {
		return v4JobCapacity{}, err
	}
	return decodeV4JobCapacity(raw, bracket)
}

func decodeV4JobCapacity(raw []byte, bracket uint64) (v4JobCapacity, error) {
	var c v4JobCapacity
	if len(raw) != v4JobBudgetSize {
		return c, errV4StoredCapacity
	}
	copy(c.plan[:], raw)
	records, size := binary.BigEndian.Uint64(raw[32:]), binary.BigEndian.Uint64(raw[40:])
	if records > math.MaxInt64 || size > math.MaxInt64 {
		return c, errV4StoredCapacity
	}
	c.balance = V4ControlCapacity{int64(records), int64(size)}
	c.maxPages = binary.BigEndian.Uint64(raw[48:])
	c.v2 = c.maxPages&v4JobCapacityV2 != 0
	c.maxPages &^= v4JobCapacityV2
	if c.plan == [32]byte{} || !c.balance.valid() || (bracket == 0) != (c.maxPages == 0) {
		return v4JobCapacity{}, errV4StoredCapacity
	}
	return c, nil
}

func (c V4ControlCapacity) valid() bool {
	limit := newV4ControlBudget()
	return c.Records >= 0 && c.Records <= limit.records && c.Bytes >= 0 && c.Bytes <= limit.remainingBytes
}

func (c v4JobCapacity) stage(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64) error {
	raw := binary.BigEndian.AppendUint64(bytes.Clone(c.plan[:]), uint64(max(0, c.balance.Records)))
	raw = binary.BigEndian.AppendUint64(raw, uint64(max(0, c.balance.Bytes)))
	pages := c.maxPages
	if c.v2 {
		pages |= v4JobCapacityV2
	}
	raw = binary.BigEndian.AppendUint64(raw, pages)
	return stageV4Metadata(ctx, st, v4JobBudgetKey(job, bracket), raw)
}

// StageV4JobCapacity charges the full job once, including a separate balance
// for its terminal operations. The applied plan digest must include all
// allowances and the full bracket plan. Retries never refill a balance.
func StageV4JobCapacity(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) error {
	return stageV4JobCapacity(ctx, st, job, plan, brackets, terminal, true)
}

// ReplayV4LegacyJobCapacity preserves the reservation layout used by older
// PREPARE entries, including their acceptance at the original capacity limit.
func ReplayV4LegacyJobCapacity(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) error {
	return stageV4JobCapacity(ctx, st, job, plan, brackets, terminal, false)
}

func stageV4JobCapacity(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity, current bool) error {
	sc := v4IndexedScope(ctx, st).pebble
	if sc == nil || job == 0 || plan == [32]byte{} || !validV4JobAllowances(brackets, terminal) {
		return ErrInvalidExportBudget
	}
	allowances := encodeV4JobAllowances(plan, brackets, terminal)
	plan = sha256.Sum256(allowances)
	prior, err := readV4JobCapacity(ctx, st, job, 0)
	if err == nil {
		if prior.plan != plan {
			return ErrMigrationOwnership
		}
		return nil
	}
	if !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	if !current {
		allowances = nil
	}
	return stageNewV4JobCapacity(ctx, st, sc, job, plan, allowances, brackets, terminal)
}

func v4JobAllowanceDigest(plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) [32]byte {
	return sha256.Sum256(encodeV4JobAllowances(plan, brackets, terminal))
}

func encodeV4JobAllowances(plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) []byte {
	raw := binary.BigEndian.AppendUint64(bytes.Clone(plan[:]), uint64(max(0, terminal.Records)))
	raw = binary.BigEndian.AppendUint64(raw, uint64(max(0, terminal.Bytes)))
	for _, bracket := range brackets {
		raw = binary.BigEndian.AppendUint64(raw, bracket.Bracket)
		raw = binary.BigEndian.AppendUint64(raw, bracket.MaxPages)
		raw = binary.BigEndian.AppendUint64(raw, uint64(max(0, bracket.Control.Records)))
		raw = binary.BigEndian.AppendUint64(raw, uint64(max(0, bracket.Control.Bytes)))
	}
	return raw
}

func v4JobAllowanceKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(v4JobAllowancePrefix), job)
}

func validV4JobAllowances(brackets []V4BracketCapacity, terminal V4ControlCapacity) bool {
	if len(brackets) == 0 || len(brackets) > v4MaxReservedBrackets || !validV4Allowance(terminal) {
		return false
	}
	var prior uint64
	for _, bracket := range brackets {
		if bracket.Bracket <= prior || bracket.MaxPages == 0 || bracket.MaxPages >= v4JobCapacityV2 || !validV4Allowance(bracket.Control) {
			return false
		}
		prior = bracket.Bracket
	}
	return true
}

func validV4Allowance(c V4ControlCapacity) bool {
	return c.Records != 0 && c.Bytes != 0 && c.valid()
}

func stageNewV4JobCapacity(ctx context.Context, st RaftControlMetadataStore, sc *raftEntryScope, job uint64, plan [32]byte, allowances []byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) error {
	budget, found, err := readV4IsolatedBudget(ctx, st)
	if err != nil {
		return err
	}
	if err := rejectV4OrphanPreparation(ctx, st, job); err != nil {
		return err
	}
	if !found {
		if err := initializeV4IsolatedBudget(ctx, sc, &budget); err != nil {
			return err
		}
	}
	key := v4JobAllowanceKey(job)
	if allowances != nil {
		budget.add(len(key), len(allowances))
	}
	budget.reserveV4Allowance(job, 0, terminal)
	for _, bracket := range brackets {
		budget.reserveV4Allowance(job, bracket.Bracket, bracket.Control)
	}
	if err := budget.stage(ctx, st); err != nil {
		return err
	}
	if err := stageV4JobBalances(ctx, st, job, plan, brackets, terminal, allowances != nil); err != nil {
		return err
	}
	if allowances == nil {
		return nil
	}
	return stageV4Metadata(ctx, st, key, allowances)
}

func stageV4JobBalances(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte,
	brackets []V4BracketCapacity, terminal V4ControlCapacity, v2 bool,
) error {
	for _, bracket := range brackets {
		credit := v4JobCapacity{plan: plan, balance: bracket.Control, maxPages: bracket.MaxPages, v2: v2}
		if err := credit.stage(ctx, st, job, bracket.Bracket); err != nil {
			return err
		}
	}
	return (v4JobCapacity{plan: plan, balance: terminal, v2: v2}).stage(ctx, st, job, 0)
}

func (b *v4ControlBudget) reserveV4Allowance(job, bracket uint64, c V4ControlCapacity) {
	b.add(len(v4JobBudgetKey(job, bracket)), v4JobBudgetSize)
	b.records -= c.Records
	b.remainingBytes -= c.Bytes
}

func readV4IsolatedBudget(ctx context.Context, st RaftControlMetadataStore) (v4ControlBudget, bool, error) {
	b := newV4ControlBudget()
	b.isolated = true
	raw, err := readV4Metadata(ctx, st, []byte(v4IsolatedBudgetKey))
	if errors.Is(err, ErrKeyNotFound) {
		if err := rejectV4OrphanCapacity(ctx, st, []byte(v4JobBudgetPrefix)); err != nil {
			return b, false, err
		}
		return b, false, nil
	}
	if err != nil {
		return b, false, err
	}
	if err := b.loadIsolatedLedger(raw); err != nil {
		return b, false, err
	}
	return b, true, nil
}

func (b *v4ControlBudget) loadIsolatedLedger(raw []byte) error {
	if _, err := b.loadLedger(raw, false); err != nil || b.certified {
		return errV4StoredCapacity
	}
	return nil
}

func initializeV4IsolatedBudget(ctx context.Context, sc *raftEntryScope, b *v4ControlBudget) error {
	// The old certified ledger may contain promises with no corresponding
	// physical records. Never convert it by counting records.
	raw, err := readV4Metadata(ctx, sc.store, []byte(v4ControlBudgetKey))
	if err == nil && (len(raw) != v4ControlBudgetBytes || binary.BigEndian.Uint64(raw)&v4CertifiedBudget != 0) {
		return ErrInvalidExportBudget
	}
	if err != nil && !errors.Is(err, ErrKeyNotFound) {
		return err
	}
	b.add(len(v4IsolatedBudgetKey), v4ControlBudgetBytes)
	// Keep the first indexed conversion bounded. Larger legacy V4
	// namespaces need a paged upgrade before accepting reservations.
	const maxUpgradeRecords = 4096
	left := maxUpgradeRecords
	for _, ns := range measuredV4Ranges {
		if err := countV4UpgradeRange(ctx, sc, b, ns, &left); err != nil {
			return err
		}
	}
	return b.err()
}

func countV4UpgradeRange(ctx context.Context, sc *raftEntryScope, b *v4ControlBudget, namespace string, left *int) (err error) {
	prefix := sc.store.keys.meta([]byte(RaftControlMetadataPrefix + namespace))
	it, err := sc.batch.NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.First(); ok; ok = it.Next() {
		if *left == 0 {
			return ErrInvalidExportBudget
		}
		*left--
		raw, err := it.ValueAndErr()
		if err != nil {
			return errors.WithStack(err)
		}
		plain, err := sc.store.decodeRaftControlValue(it.Key(), raw)
		if err != nil {
			return err
		}
		b.add(len(it.Key())-len(prefix)+len(namespace), len(plain))
		if err := b.err(); err != nil {
			return err
		}
	}
	return errors.WithStack(it.Error())
}

func v4JobAdmissionBudget(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, allowMissing bool, measuredCredit int64) (v4ControlBudget, error) {
	if job != 0 {
		if _, err := readV4Metadata(ctx, st, v4ParticipantAbortKey(job)); !errors.Is(err, ErrKeyNotFound) {
			return v4ControlBudget{}, errors.Join(ErrMigrationOwnership, err)
		}
	}
	main, err := readV4JobCapacity(ctx, st, job, 0)
	if errors.Is(err, ErrKeyNotFound) {
		prefix := binary.BigEndian.AppendUint64([]byte(v4JobBudgetPrefix), job)
		if err := rejectV4OrphanCapacity(ctx, st, prefix); err != nil {
			return v4ControlBudget{}, err
		}
		if err := rejectV4OrphanPreparation(ctx, st, job); err != nil {
			return v4ControlBudget{}, err
		}
		return v4AdmissionBudgetWithCredit(ctx, st, allowMissing, measuredCredit)
	}
	if err != nil {
		return v4ControlBudget{}, err
	}
	if err := requireV4IsolatedBudget(ctx, st); err != nil {
		return v4ControlBudget{}, err
	}
	c, err := readV4BracketAllowance(ctx, st, job, bracket, main)
	if err != nil {
		return v4ControlBudget{}, err
	}
	// The global balance already includes this credit. Convert it into
	// actual V4 records without charging the global balance again.
	return v4ControlBudget{
		records: c.balance.Records, remainingBytes: c.balance.Bytes,
		job: job, bracket: bracket, jobPlan: c.plan, maxPages: c.maxPages, jobV2: c.v2,
	}, nil
}

func readV4BracketAllowance(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64, main v4JobCapacity) (v4JobCapacity, error) {
	if bracket == 0 {
		return main, nil
	}
	c, err := readV4JobCapacity(ctx, st, job, bracket)
	if errors.Is(err, ErrKeyNotFound) {
		return v4JobCapacity{}, ErrMigrationOwnership
	}
	if err != nil {
		return v4JobCapacity{}, err
	}
	if c.plan != main.plan || c.v2 != main.v2 {
		return v4JobCapacity{}, ErrMigrationOwnership
	}
	return c, nil
}

func rejectV4OrphanPreparation(ctx context.Context, st RaftControlMetadataStore, job uint64) error {
	for _, key := range [][]byte{v4SourcePreparationReceiptKey(job), v4TargetPreparationKey(job)} {
		_, err := readV4Metadata(ctx, st, key)
		if err == nil {
			return ErrInvalidExportBudget
		}
		if !errors.Is(err, ErrKeyNotFound) {
			return err
		}
	}
	return nil
}

func (b v4ControlBudget) stageJob(ctx context.Context, st RaftControlMetadataStore) error {
	balance := V4ControlCapacity{b.records, b.remainingBytes}
	if !balance.valid() {
		return ErrInvalidExportBudget
	}
	return (v4JobCapacity{plan: b.jobPlan, balance: balance, maxPages: b.maxPages, v2: b.jobV2}).stage(ctx, st, b.job, b.bracket)
}

// BracketCapacity sizes an admitted profile for its maximum number of pages,
// including the empty terminal page and the transient successor slot.
func (t *MigrationV4Transfer) BracketCapacity(maxPages uint64) (V4BracketCapacity, error) {
	s := t.job
	limits, err := s.authenticateProfile(t.ctx, t.authority.PageProfile)
	if err != nil {
		return V4BracketCapacity{}, err
	}
	b := newV4ControlBudget()
	if maxPages == 0 || maxPages > maxSnapshotVersionCount/2 || limits.Bytes > maxSnapshotValueSize-sha256.Size {
		return V4BracketCapacity{}, ErrInvalidExportBudget
	}
	slotKeyBytes := len(s.key('p', 0))
	pageBytes := int64(slotKeyBytes+v4ControlFieldPairBytes+sha256.Size) + int64(limits.Bytes)
	dirBytes := int64(len(s.directoryKey(1)) + v4ControlFieldPairBytes + v4SequenceBytes)
	b.add(len(s.key('h', 0)), len(s.header))
	b.add(len(s.key('l', 0)), v4ProfileBytes)
	b.add(len(s.key('n', 0)), v4ProgressBytes)
	b.add(len(s.key('s', 0)), v4SealReservationBytes(len(s.end)))
	if b.err() != nil || int64(maxPages) > b.remainingBytes/(pageBytes+dirBytes) {
		return V4BracketCapacity{}, ErrInvalidExportBudget
	}
	const recordsPerPage = 2 // the page and its directory slot
	b.records -= recordsPerPage * int64(maxPages)
	// Each nonterminal prefix has at most maxPages-1 persisted pages.
	// Its terminal placeholder fits in the remaining page slot.
	b.remainingBytes -= int64(maxPages) * (pageBytes + dirBytes)
	if err := b.err(); err != nil {
		return V4BracketCapacity{}, err
	}
	base := newV4ControlBudget()
	return V4BracketCapacity{
		Bracket: s.identity.BracketID, MaxPages: maxPages,
		Control: V4ControlCapacity{base.records - b.records, base.remainingBytes - b.remainingBytes},
	}, nil
}

// A missing ledger is only an upgrade boundary if no reservation has ever
// been staged. Any surviving balance must block a new initialization.
func rejectV4OrphanCapacity(ctx context.Context, st RaftControlMetadataStore, namespace []byte) (err error) {
	s, ok := st.(*pebbleStore)
	if !ok {
		return nil
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	prefix := s.keys.meta(append([]byte(RaftControlMetadataPrefix), namespace...))
	it, err := s.raftEntryReader(ctx).NewIterWithContext(ctx, &pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	if it.First() {
		return ErrInvalidExportBudget
	}
	return errors.WithStack(it.Error())
}

// ReadV4JobAllowances reads the original reservation, including capacity
// already consumed by a receipt or checkpoint.
func ReadV4JobAllowances(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte) ([]V4BracketCapacity, V4ControlCapacity, error) {
	raw, err := readV4Metadata(ctx, st, v4JobAllowanceKey(job))
	if err != nil {
		return nil, V4ControlCapacity{}, errors.WithStack(err)
	}
	terminal, brackets, err := decodeV4JobAllowances(raw)
	if err != nil {
		return nil, V4ControlCapacity{}, errors.WithStack(err)
	}
	if !bytes.Equal(raw[:sha256.Size], plan[:]) {
		return nil, V4ControlCapacity{}, ErrMigrationOwnership
	}
	if err := CheckV4JobCapacity(ctx, st, job, plan, brackets, terminal); err != nil {
		return nil, V4ControlCapacity{}, err
	}
	return brackets, terminal, nil
}

// CheckV4JobCapacity verifies that every credit record still belongs to the
// reserved plan without spending or reconstructing missing credit.
func CheckV4JobCapacity(ctx context.Context, st RaftControlMetadataStore, job uint64, plan [32]byte, brackets []V4BracketCapacity, terminal V4ControlCapacity) error {
	if err := requireV4IsolatedBudget(ctx, st); err != nil {
		return err
	}
	digest := v4JobAllowanceDigest(plan, brackets, terminal)
	if err := checkV4JobBalance(ctx, st, job, 0, 0, terminal, digest); err != nil {
		return err
	}
	for _, bracket := range brackets {
		if err := checkV4JobBalance(ctx, st, job, bracket.Bracket, bracket.MaxPages, bracket.Control, digest); err != nil {
			return err
		}
	}
	return nil
}

func requireV4IsolatedBudget(ctx context.Context, st RaftControlMetadataStore) error {
	_, found, err := readV4IsolatedBudget(ctx, st)
	if err != nil {
		return err
	}
	if !found {
		return ErrInvalidExportBudget
	}
	return nil
}

func checkV4JobBalance(ctx context.Context, st RaftControlMetadataStore, job, bracket, maxPages uint64,
	limit V4ControlCapacity, digest [32]byte,
) error {
	c, err := readV4JobCapacity(ctx, st, job, bracket)
	if err != nil {
		return err
	}
	if c.plan != digest || c.maxPages != maxPages || c.balance.Records > limit.Records || c.balance.Bytes > limit.Bytes {
		return ErrMigrationOwnership
	}
	return nil
}

func (t *MigrationV4Transfer) CheckReservedProfile(c GenerationCapacity) error {
	if err := t.CheckGenerationCapacity(c); err != nil {
		return err
	}
	actual, err := t.job.readProfile(t.ctx, t.st)
	if err != nil {
		return err
	}
	expected, err := t.job.authenticateProfile(t.ctx, t.authority.PageProfile)
	if err != nil {
		return err
	}
	if expected != actual {
		return ErrMigrationOwnership
	}
	return nil
}

// V4SourceCheckpointFloor is the minimum budget for the source header,
// seal, and one record per planned page, with its ordered skipped positions.
// The exporter must also charge the actual encoded records before transfer.
func V4SourceCheckpointFloor(headerBytes int, profile MigrationV4PageLimits, maxPages uint64, checkpointRecords bool) (V4ControlCapacity, error) {
	const legacyCursorPositionOverhead = 32
	const maxCursorPositionOverhead = 64 // JSON fields and encoded timestamp and lengths
	const checkpointEnvelopeBytes = 2048
	const checkpointKeyBytes = 64
	const openingAndSealRecords = 2
	if !validV4ExportProfile(profile) || maxPages == 0 || maxPages > maxSnapshotVersionCount-openingAndSealRecords {
		return V4ControlCapacity{}, ErrInvalidExportBudget
	}
	page := int64(profile.Bytes) + int64(profile.KeyBytes) + int64(profile.ScanRows)*legacyCursorPositionOverhead +
		checkpointKeyBytes + v4ControlFieldPairBytes
	fixed := int64(headerBytes) + int64(profile.KeyBytes) + openingAndSealRecords*(checkpointKeyBytes+v4ControlFieldPairBytes)
	if checkpointRecords {
		page = 2*int64(profile.Bytes) + 2*int64(profile.KeyBytes) + int64(profile.ScanRows)*maxCursorPositionOverhead +
			checkpointKeyBytes + v4ControlFieldPairBytes + checkpointEnvelopeBytes
		fixed = 4*int64(headerBytes) + int64(profile.KeyBytes) + openingAndSealRecords*(checkpointKeyBytes+v4ControlFieldPairBytes+checkpointEnvelopeBytes)
	}
	limit := newV4ControlBudget()
	if fixed <= 0 || fixed >= limit.remainingBytes || int64(maxPages) > (limit.remainingBytes-fixed)/page {
		return V4ControlCapacity{}, ErrInvalidExportBudget
	}
	return V4ControlCapacity{Records: int64(maxPages) + openingAndSealRecords, Bytes: fixed + int64(maxPages)*page}, nil
}
