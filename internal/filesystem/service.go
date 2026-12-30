package filesystem

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"math"
	"math/big"
	"time"

	"github.com/bootjp/elastickv/internal/fskeys"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const (
	RootInode uint64 = 1

	bytesPerMiB                     uint64 = 1 << 20
	DefaultChunkSize                       = 4 * bytesPerMiB
	defaultGeneration               uint64 = 1
	initialEpoch                    uint64 = 1
	directoryInitialNlink           uint32 = 2
	fileInitialNlink                uint32 = 1
	rootParentInode                 uint64 = RootInode
	randomRetryLimit                       = 16
	randomUint64Bytes                      = 8
	maxReadSize                            = 64 * bytesPerMiB
	maxObservedReadKeys                    = 16
	maxScanPageSize                        = 1024
	defaultOpenHandleLeaseTTL              = 5 * time.Minute
	defaultLeaseReaperLimit                = 256
	statFSScanPageSize                     = 512
	chunkDeleteTxnPageSize                 = 512
	chunkDeleteWriteConflictRetries        = 8
	chunkDeleteWriteConflictBackoff        = 10 * time.Millisecond
	openRefScanLimit                       = 2
	openTxnRetryLimit                      = 4
	rootInitializationRetryLimit           = 4
	writeConflictRetryLimit                = 256
	writeConflictRetryBudget               = 30 * time.Second
	writeConflictMaxBackoffMillis          = 100
	writeConflictMaxBackoffShift           = 7
)

var (
	ErrStoreRequired       = errors.New("filesystem: store is required")
	ErrDispatcherRequired  = errors.New("filesystem: dispatcher is required")
	ErrNotFound            = errors.New("filesystem: no such file or directory")
	ErrExists              = errors.New("filesystem: file exists")
	ErrNotDir              = errors.New("filesystem: not a directory")
	ErrIsDir               = errors.New("filesystem: is a directory")
	ErrNotEmpty            = errors.New("filesystem: directory not empty")
	ErrCrossDevice         = errors.New("filesystem: cross-domain rename")
	ErrInvalid             = errors.New("filesystem: invalid argument")
	ErrUnsupported         = errors.New("filesystem: operation not supported")
	ErrStaleHome           = errors.New("filesystem: stale or migrating file home")
	ErrContentionLimit     = errors.New("filesystem: contention retry limit reached")
	ErrMoveJobNotFound     = errors.New("filesystem: move job not found")
	ErrMoveFenceLost       = errors.New("filesystem: move job lost its epoch fence")
	ErrPlacementRequired   = errors.New("filesystem: placement resolver is required")
	ErrInodeCollisionLimit = errors.New("filesystem: inode allocation collision limit reached")
)

type FileType string

const (
	TypeFile      FileType = "file"
	TypeDirectory FileType = "directory"
)

type Dispatcher interface {
	Dispatch(context.Context, *kv.OperationGroup[kv.OP]) (*kv.CoordinateResponse, error)
}

type OperationalObserver interface {
	ObserveChunkRead(time.Duration)
	ObserveChunkWrite(time.Duration)
	ObserveHomeEpochConflict()
	ObserveInodeIDCollisionRetry()
	ObserveMoveJob(jobID []byte, active bool)
	ObservePlacementStats(PlacementStats)
}

type linearizableReader interface {
	LinearizableRead(context.Context) (uint64, error)
}

type leaseReader interface {
	LeaseRead(context.Context) (uint64, error)
}

type allGroupsLeaseReader interface {
	LeaseReadAllGroups(context.Context) error
}

// allGroupsLeaseTimestampReader is the richer all-group fence that also
// returns the greatest commit timestamp applied by any fenced group leader.
// A follower's local LastCommitTS can lag behind that watermark, and its
// reads are proxied to the leader at the chosen snapshot, so the snapshot
// must be at least as fresh as the fence or the follower misses writes the
// fence already made visible (including its own forwarded writes).
type allGroupsLeaseTimestampReader interface {
	LeaseReadAllGroupsTimestamp(context.Context) (uint64, error)
}

type InodeMeta struct {
	Inode      uint64   `json:"inode"`
	Parent     uint64   `json:"parent"`
	Type       FileType `json:"type"`
	Mode       uint32   `json:"mode"`
	UID        uint32   `json:"uid"`
	GID        uint32   `json:"gid"`
	Size       uint64   `json:"size"`
	AtimeNsec  int64    `json:"atime_nsec"`
	MtimeNsec  int64    `json:"mtime_nsec"`
	CtimeNsec  int64    `json:"ctime_nsec"`
	ChunkSize  uint64   `json:"chunk_size"`
	HomeSlot   uint64   `json:"home_slot"`
	Epoch      uint64   `json:"epoch"`
	Nlink      uint32   `json:"nlink"`
	Generation uint64   `json:"generation"`
	Orphaned   bool     `json:"orphaned,omitempty"`
}

type HomeState string

const (
	HomeStateActive    HomeState = "active"
	HomeStateMigrating HomeState = "migrating"
)

type Home struct {
	HomeSlot       uint64    `json:"home_slot"`
	TargetHomeSlot uint64    `json:"target_home_slot,omitempty"`
	State          HomeState `json:"state"`
	Epoch          uint64    `json:"epoch"`
}

type DirEntry struct {
	Inode uint64   `json:"inode"`
	Type  FileType `json:"type"`
}

type Stat struct {
	Inode      uint64
	Generation uint64
	Type       FileType
	Mode       uint32
	UID        uint32
	GID        uint32
	Size       uint64
	Nlink      uint32
	AtimeNsec  int64
	MtimeNsec  int64
	CtimeNsec  int64
}

type CreateOptions struct {
	Mode     uint32
	UID      uint32
	GID      uint32
	ClientID []byte
}

type CreateResult struct {
	Inode uint64
	FH    uint64
	Stat  Stat
}

type SetAttrMask struct {
	Mode  bool
	UID   bool
	GID   bool
	Size  bool
	Atime bool
	Mtime bool
}

type SetAttr struct {
	Mode      uint32
	UID       uint32
	GID       uint32
	Size      uint64
	AtimeNsec int64
	MtimeNsec int64
}

type Dirent struct {
	Name  []byte
	Inode uint64
	Type  FileType
}

type ReaddirResult struct {
	Entries    []Dirent
	NextCookie string
}

type StatFS struct {
	ChunkSize uint64
	Files     uint64
	FreeFiles uint64
	Capacity  uint64
	Free      uint64
}

type FSUsage struct {
	Files uint64 `json:"files"`
	Bytes uint64 `json:"bytes"`
}

type routedFSUsageCounter struct {
	FilesAdd uint64 `json:"files_add"`
	FilesSub uint64 `json:"files_sub"`
	BytesAdd uint64 `json:"bytes_add"`
	BytesSub uint64 `json:"bytes_sub"`
}

type usageDelta struct {
	filesAdd uint64
	filesSub uint64
	bytesAdd uint64
	bytesSub uint64
}

type chunkDeletePlan struct {
	homeSlot        uint64
	inode           uint64
	start           []byte
	chunkSize       uint64
	protectLiveSize bool
	finalizeOrphan  bool
}

type OpenHandleLease struct {
	Inode       uint64 `json:"inode"`
	ClientID    []byte `json:"client_id"`
	FH          uint64 `json:"fh"`
	CreatedNsec int64  `json:"created_nsec"`
	ExpiresNsec int64  `json:"expires_nsec,omitempty"`
}

type LeaseReapStats struct {
	ExpiredRefs        uint64
	OrphanedInodesGCed uint64
}

type Service struct {
	// Journal commits within one mount share a session row. Keep a later
	// two-phase prepare from meeting this mount's own prepared session lock.
	journalCommitPermit chan struct{}
	store               store.MVCCStore
	dispatch            Dispatcher
	chunkSize           uint64
	openLeaseTTL        time.Duration
	capacity            uint64
	maxFiles            uint64
	now                 func() time.Time
	allocID             func() (uint64, error)
	homeSlot            func(uint64) uint64
	observer            OperationalObserver
	readObserver        kv.Coordinator
}

type Option func(*Service)

func WithChunkSize(size uint64) Option {
	return func(s *Service) {
		if size > 0 {
			s.chunkSize = size
		}
	}
}

func WithClock(now func() time.Time) Option {
	return func(s *Service) {
		if now != nil {
			s.now = now
		}
	}
}

func WithIDAllocator(alloc func() (uint64, error)) Option {
	return func(s *Service) {
		if alloc != nil {
			s.allocID = alloc
		}
	}
}

func WithHomeSlotAllocator(homeSlot func(uint64) uint64) Option {
	return func(s *Service) {
		if homeSlot != nil {
			s.homeSlot = homeSlot
		}
	}
}

func WithOpenHandleLeaseTTL(ttl time.Duration) Option {
	return func(s *Service) {
		if ttl >= 0 {
			s.openLeaseTTL = ttl
		}
	}
}

func WithCapacity(capacity uint64) Option {
	return func(s *Service) {
		s.capacity = capacity
	}
}

func WithMaxFiles(maxFiles uint64) Option {
	return func(s *Service) {
		s.maxFiles = maxFiles
	}
}

func WithOperationalObserver(observer OperationalObserver) Option {
	return func(s *Service) {
		s.observer = observer
	}
}

// WithReadObserver enables bounded, leader-local KeyViz observations for
// public FUSE reads and mutation probes before transaction dispatch.
func WithReadObserver(observer kv.Coordinator) Option {
	return func(s *Service) {
		s.readObserver = observer
	}
}

func (s *Service) observeReadKey(ctx context.Context, key []byte) {
	if s.readObserver != nil && s.readObserver.IsLeaderForKey(key) {
		kv.ObserveReadForKeyThrough(s.readObserver, ctx, key)
	}
}

func (s *Service) observeReadResult(ctx context.Context, key []byte, err error) {
	if err == nil || errors.Is(err, ErrNotFound) {
		s.observeReadKey(ctx, key)
	}
}

func (s *Service) markUnattributableReadForRange(start, end []byte, extraKeys ...[]byte) {
	if s.readObserver == nil {
		return
	}
	for _, key := range extraKeys {
		if s.readObserver.IsLeaderForKey(key) {
			kv.MarkUnattributableClientReadThrough(s.readObserver, 0)
			return
		}
	}
	if s.hasLocalReadRangeLeader(start, end) {
		kv.MarkUnattributableClientReadThrough(s.readObserver, 0)
	}
}

func (s *Service) hasLocalReadRangeLeader(start, end []byte) bool {
	if routes, ok := s.store.(interface {
		ReadFenceTargetsForRange([]byte, []byte) []kv.ReadFenceTarget
	}); ok {
		if leaders, ok := s.readObserver.(interface{ IsLeaderForGroup(uint64) bool }); ok {
			for _, target := range routes.ReadFenceTargetsForRange(start, end) {
				if target.GroupID != 0 && leaders.IsLeaderForGroup(target.GroupID) ||
					target.GroupID == 0 && s.readObserver.IsLeaderForKey(target.Key) {
					return true
				}
			}
			return false
		}
	}
	return s.readObserver.IsLeaderForKey(start)
}

func (s *Service) readChunkAt(ctx context.Context, key []byte, ts uint64, observe bool) ([]byte, error) {
	raw, err := s.store.GetAt(ctx, key, ts)
	if observe && (err == nil || errors.Is(err, store.ErrKeyNotFound)) {
		s.observeReadKey(ctx, key)
	}
	return raw, errors.WithStack(err)
}

func NewService(st store.MVCCStore, dispatch Dispatcher, opts ...Option) (*Service, error) {
	if st == nil {
		return nil, ErrStoreRequired
	}
	if dispatch == nil {
		return nil, ErrDispatcherRequired
	}
	s := &Service{
		journalCommitPermit: make(chan struct{}, 1),
		store:               st,
		dispatch:            dispatch,
		chunkSize:           DefaultChunkSize,
		openLeaseTTL:        defaultOpenHandleLeaseTTL,
		now:                 time.Now,
		allocID:             randomNonZeroUint64,
		homeSlot: func(inode uint64) uint64 {
			return inode
		},
	}
	s.journalCommitPermit <- struct{}{}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

func (s *Service) InitializeRoot(ctx context.Context, mode uint32, uid uint32, gid uint32) error {
	var lastErr error
	for range rootInitializationRetryLimit {
		err := s.initializeRootOnce(ctx, mode, uid, gid)
		if errors.Is(err, kv.ErrTransactionOutcomeUnknown) {
			if s.rootVisibleAfterUnknown(ctx) {
				return nil
			}
			return err
		}
		if !isRootInitializationConflict(err) {
			return err
		}
		lastErr = err
	}
	return lastErr
}

func (s *Service) rootVisibleAfterUnknown(ctx context.Context) bool {
	ts, err := s.readTS(ctx)
	if err != nil {
		return false
	}
	_, err = s.inodeAt(ctx, RootInode, ts)
	return err == nil
}

func (s *Service) initializeRootOnce(ctx context.Context, mode uint32, uid uint32, gid uint32) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	if _, err := s.inodeAt(ctx, RootInode, ts); err == nil {
		return nil
	} else if !errors.Is(err, ErrNotFound) {
		return err
	}
	now := s.now().UnixNano()
	meta := InodeMeta{
		Inode:      RootInode,
		Parent:     rootParentInode,
		Type:       TypeDirectory,
		Mode:       mode,
		UID:        uid,
		GID:        gid,
		AtimeNsec:  now,
		MtimeNsec:  now,
		CtimeNsec:  now,
		ChunkSize:  s.chunkSize,
		HomeSlot:   s.homeSlot(RootInode),
		Epoch:      initialEpoch,
		Nlink:      directoryInitialNlink,
		Generation: defaultGeneration,
	}
	home := Home{HomeSlot: meta.HomeSlot, State: HomeStateActive, Epoch: initialEpoch}
	elems, err := putElems(
		jsonPut(fskeys.InodeKey(RootInode), meta),
		jsonPut(fskeys.HomeKey(RootInode), home),
		jsonPut(fskeys.DirVersionKey(RootInode), unixNsecVersion(now)),
	)
	if err != nil {
		return err
	}
	readKeys := [][]byte{fskeys.InodeKey(RootInode)}
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, usageDelta{filesAdd: 1})
	if err != nil {
		return err
	}
	// Through dispatchTxn, not Dispatch: root creation spans the inode, home,
	// directory, and usage routes, so after cutover it needs the same Phase-D
	// voucher as every other transactional path. Dispatching directly here
	// bypassed it and failed root creation with ErrTSOTimestampPrePhaseD.
	return errors.Wrap(s.dispatchTxn(ctx, ts, elems, readKeys), "filesystem initialize root")
}

func (s *Service) Resolve(ctx context.Context, parent uint64, name []byte) (uint64, error) {
	if err := validateName(name); err != nil {
		return 0, err
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return 0, err
	}
	parentMeta, err := s.inodeAt(ctx, parent, ts)
	if err == nil || errors.Is(err, ErrNotFound) {
		s.observeReadKey(ctx, fskeys.InodeKey(parent))
	}
	if err != nil {
		return 0, err
	}
	if parentMeta.Type != TypeDirectory {
		return 0, ErrNotDir
	}
	entry, err := s.dirEntryAt(ctx, parent, name, ts)
	if err == nil || errors.Is(err, ErrNotFound) {
		s.observeReadKey(ctx, fskeys.DirEntryKey(parent, name))
	}
	if err != nil {
		return 0, err
	}
	return entry.Inode, nil
}

func (s *Service) GetAttr(ctx context.Context, inode uint64) (Stat, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return Stat{}, err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return Stat{}, err
	}
	return meta.Stat(), nil
}

//nolint:cyclop // SetAttr mirrors filesystem setattr masks; each branch maps one protocol bit.
func (s *Service) SetAttr(ctx context.Context, inode uint64, mask SetAttrMask, attrs SetAttr) (Stat, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return Stat{}, err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return Stat{}, err
	}
	if mask.Size {
		err := s.ensureActiveHomeAt(ctx, meta, ts)
		s.observeHomeRead(ctx, inode, err)
		if err != nil {
			return Stat{}, err
		}
	}
	elems := make([]*kv.Elem[kv.OP], 0)
	readKeys := [][]byte{fskeys.InodeKey(inode), fskeys.HomeKey(inode)}
	oldSize := meta.Size
	var delta usageDelta
	var chunkDeletes *chunkDeletePlan
	if mask.Size {
		var sizeElems []*kv.Elem[kv.OP]
		var sizeReads [][]byte
		var sizeDelta usageDelta
		ts, meta, sizeElems, sizeReads, sizeDelta, chunkDeletes, oldSize, err = s.setAttrSizeTxnParts(ctx, inode, attrs.Size, meta)
		if err != nil {
			return Stat{}, err
		}
		elems = append(elems, sizeElems...)
		readKeys = append(readKeys, sizeReads...)
		delta = delta.merge(sizeDelta)
	}
	now := s.now().UnixNano()
	if mask.Mode {
		meta.Mode = attrs.Mode
	}
	if mask.UID {
		meta.UID = attrs.UID
	}
	if mask.GID {
		meta.GID = attrs.GID
	}
	if mask.Atime {
		meta.AtimeNsec = attrs.AtimeNsec
	}
	if mask.Mtime {
		meta.MtimeNsec = attrs.MtimeNsec
	} else if mask.Size && attrs.Size != oldSize {
		meta.MtimeNsec = now
	}
	meta.CtimeNsec = now
	elem, err := putElem(fskeys.InodeKey(inode), meta)
	if err != nil {
		return Stat{}, err
	}
	elems = append(elems, elem)
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return Stat{}, err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		if mask.Size {
			return Stat{}, s.translateHomeConflict(ctx, meta, err)
		}
		return Stat{}, err
	}
	if err := s.finishCommittedChunkDeletes(ctx, chunkDeletes); err != nil {
		return Stat{}, err
	}
	return meta.Stat(), nil
}

func (s *Service) setAttrSizeTxnParts(
	ctx context.Context,
	inode uint64,
	size uint64,
	meta *InodeMeta,
) (uint64, *InodeMeta, []*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, uint64, error) {
	if meta.Type == TypeDirectory {
		return 0, nil, nil, nil, usageDelta{}, nil, 0, ErrIsDir
	}
	oldSize := meta.Size
	var (
		ts        uint64
		err       error
		refreshed bool
	)
	ts, meta, refreshed, err = s.cleanupStaleChunksBeforeSizeChange(ctx, inode, meta)
	if err != nil {
		return 0, nil, nil, nil, usageDelta{}, nil, 0, err
	}
	if refreshed {
		oldSize = meta.Size
	}
	chunkSize := meta.effectiveChunkSize(s.chunkSize)
	var elems []*kv.Elem[kv.OP]
	var readKeys [][]byte
	var delta usageDelta
	var chunkDeletes *chunkDeletePlan
	if size < meta.Size {
		elems, readKeys, delta, chunkDeletes, err = s.truncateChunkElems(ctx, meta, ts, size, chunkSize)
		if err != nil {
			return 0, nil, nil, nil, usageDelta{}, nil, 0, err
		}
	}
	meta.Size = size
	return ts, meta, elems, readKeys, delta, chunkDeletes, oldSize, nil
}

func (s *Service) Create(ctx context.Context, parent uint64, name []byte, opts CreateOptions) (CreateResult, error) {
	return s.createNodeWithIntent(ctx, parent, name, TypeFile, opts)
}

func (s *Service) Mkdir(ctx context.Context, parent uint64, name []byte, opts CreateOptions) (CreateResult, error) {
	return s.createNodeWithIntent(ctx, parent, name, TypeDirectory, opts)
}

func (s *Service) Open(ctx context.Context, inode uint64, clientID []byte) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, writeConflictRetryBudget)
	defer cancel()
	collisions := 0
	for attempt := range writeConflictRetryLimit {
		if err := ctx.Err(); err != nil {
			return 0, errors.WithStack(err)
		}
		fh, err := s.allocID()
		if err != nil {
			return 0, err
		}
		err = s.openWithHandle(ctx, inode, clientID, fh)
		if err == nil {
			return fh, nil
		}
		if errors.Is(err, ErrExists) {
			collisions++
			if collisions == openTxnRetryLimit {
				return 0, err
			}
			continue
		}
		if !isDefinitiveWriteConflict(err) {
			return 0, err
		}
		if attempt == writeConflictRetryLimit-1 {
			return 0, ErrContentionLimit
		}
		if err := waitWriteConflictRetry(ctx, attempt); err != nil {
			return 0, err
		}
	}
	return 0, ErrContentionLimit
}

func (s *Service) openWithHandle(ctx context.Context, inode uint64, clientID []byte, fh uint64) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return err
	}
	if meta.Orphaned || meta.Nlink == 0 {
		return ErrNotFound
	}
	refKey := fskeys.RefKey(inode, clientID, fh)
	if _, err := s.store.GetAt(ctx, refKey, ts); err == nil {
		s.observeReadKey(ctx, refKey)
		return ErrExists
	} else if !errors.Is(err, store.ErrKeyNotFound) {
		return errors.Wrap(err, "filesystem read open handle lease")
	}
	s.observeReadKey(ctx, refKey)
	refElem, err := s.refPutElem(inode, clientID, fh)
	if err != nil {
		return err
	}
	fenceElem, err := s.refFenceElem(inode)
	if err != nil {
		return err
	}
	_, err = s.dispatchTxnWithPrimaryPolicy(ctx, ts, []*kv.Elem[kv.OP]{refElem, fenceElem}, [][]byte{
		fskeys.InodeKey(inode),
		refKey,
		fskeys.RefFenceKey(inode),
	}, false, refKey)
	return err
}

//nolint:cyclop // Read handles EOF, sparse chunks, and chunk boundary copying in one linear path.
func (s *Service) Read(ctx context.Context, inode uint64, _ uint64, offset uint64, size uint64) ([]byte, error) {
	started := time.Now()
	defer func() {
		if s.observer != nil {
			s.observer.ObserveChunkRead(time.Since(started))
		}
	}()
	if size > maxReadSize {
		return nil, ErrInvalid
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return nil, err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadKey(ctx, fskeys.InodeKey(inode))
	if err != nil {
		return nil, err
	}
	if meta.Type == TypeDirectory {
		return nil, ErrIsDir
	}
	if offset >= meta.Size || size == 0 {
		return []byte{}, nil
	}
	end := boundedEnd(offset, size, meta.Size)
	outLen, err := checkedInt(end - offset)
	if err != nil {
		return nil, err
	}
	out := make([]byte, outLen)
	if len(out) == 0 {
		return out, nil
	}
	chunkSize := meta.effectiveChunkSize(s.chunkSize)
	home := meta.HomeSlot
	first := offset / chunkSize
	last := (end - 1) / chunkSize
	// A large read cannot be represented by a bounded set of point keys.
	observeKeys := last-first < maxObservedReadKeys-1
	if !observeKeys {
		s.markUnattributableReadForRange(
			fskeys.ChunkKey(home, inode, first), scanCursorAfter(fskeys.ChunkKey(home, inode, last)),
			fskeys.InodeKey(inode),
		)
	}
	for idx := first; idx <= last; idx++ {
		chunkStart := idx * chunkSize
		chunkEnd := saturatingAddUint64(chunkStart, chunkSize)
		readStart := max(offset, chunkStart)
		readEnd := min(end, chunkEnd)
		chunkKey := fskeys.ChunkKey(home, inode, idx)
		raw, getErr := s.readChunkAt(ctx, chunkKey, ts, observeKeys)
		if getErr != nil {
			if errors.Is(getErr, store.ErrKeyNotFound) {
				continue
			}
			return nil, errors.Wrap(getErr, "filesystem read chunk")
		}
		chunkOff, err := checkedInt(readStart - chunkStart)
		if err != nil {
			return nil, err
		}
		outOff, err := checkedInt(readStart - offset)
		if err != nil {
			return nil, err
		}
		n, err := checkedInt(readEnd - readStart)
		if err != nil {
			return nil, err
		}
		if chunkOff >= len(raw) {
			continue
		}
		copy(out[outOff:outOff+n], raw[chunkOff:min(len(raw), chunkOff+n)])
	}
	return out, nil
}

func (s *Service) Write(ctx context.Context, inode uint64, _ uint64, offset uint64, data []byte) (int, error) {
	started := time.Now()
	defer func() {
		if s.observer != nil {
			s.observer.ObserveChunkWrite(time.Since(started))
		}
	}()
	// Keep the caller's bytes stable while an OCC abort causes a fresh plan.
	data = bytes.Clone(data)
	ctx, cancel := context.WithTimeout(ctx, writeConflictRetryBudget)
	defer cancel()
	return s.retryWrite(ctx, inode, offset, data)
}

func (s *Service) retryWrite(ctx context.Context, inode uint64, offset uint64, data []byte) (int, error) {
	for attempt := range writeConflictRetryLimit {
		if err := ctx.Err(); err != nil {
			return 0, errors.WithStack(err)
		}
		n, err := s.writeOnce(ctx, inode, offset, data)
		if !isDefinitiveWriteConflict(err) {
			return n, err
		}
		if err := ctx.Err(); err != nil {
			return 0, errors.WithStack(err)
		}
		if attempt == writeConflictRetryLimit-1 {
			return 0, ErrContentionLimit
		}
		if err := waitWriteConflictRetry(ctx, attempt); err != nil {
			return 0, err
		}
	}
	return 0, ErrContentionLimit
}

func isDefinitiveWriteConflict(err error) bool {
	return err != nil && !errors.Is(err, kv.ErrTransactionOutcomeUnknown) &&
		(errors.Is(err, store.ErrWriteConflict) || errors.Is(err, kv.ErrTxnLocked))
}

func waitWriteConflictRetry(ctx context.Context, attempt int) error {
	maxDelay := min(1<<min(attempt, writeConflictMaxBackoffShift), writeConflictMaxBackoffMillis)
	jitter, err := rand.Int(rand.Reader, big.NewInt(int64(maxDelay+1)))
	if err != nil {
		return errors.Wrap(err, "choose filesystem write retry backoff")
	}
	wait := time.NewTimer(time.Duration(jitter.Int64()) * time.Millisecond)
	defer wait.Stop()
	select {
	case <-ctx.Done():
		return errors.WithStack(ctx.Err())
	case <-wait.C:
		return nil
	}
}

//nolint:cyclop // writeOnce performs chunk read-modify-write and metadata update atomically.
func (s *Service) writeOnce(ctx context.Context, inode uint64, offset uint64, data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	writeLen := uint64(len(data))
	end, overflow := addUint64(offset, writeLen)
	if overflow {
		return 0, ErrInvalid
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return 0, err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return 0, err
	}
	if meta.Type == TypeDirectory {
		return 0, ErrIsDir
	}
	err = s.ensureActiveHomeAt(ctx, meta, ts)
	s.observeHomeRead(ctx, inode, err)
	if err != nil {
		return 0, err
	}
	if end > meta.Size {
		ts, meta, _, err = s.cleanupStaleChunksBeforeSizeChange(ctx, inode, meta)
		if err != nil {
			return 0, err
		}
	}
	elems, readKeys, err := s.planWriteTxn(ctx, meta, ts, offset, end, data)
	if err != nil {
		return 0, err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		return 0, s.translateHomeConflict(ctx, meta, err)
	}
	return len(data), nil
}

// planWriteTxn reads every chunk and metadata predicate at ts. The caller
// must dispatch the returned effects with that same timestamp.
func (s *Service) planWriteTxn(ctx context.Context, meta *InodeMeta, ts, offset, end uint64, data []byte) ([]*kv.Elem[kv.OP], [][]byte, error) {
	inode := meta.Inode
	chunkSize := meta.effectiveChunkSize(s.chunkSize)
	first := offset / chunkSize
	last := (end - 1) / chunkSize
	elemCap, err := checkedInt(last - first + uint64(directoryInitialNlink))
	if err != nil {
		return nil, nil, err
	}
	chunkLen, err := checkedInt(chunkSize)
	if err != nil {
		return nil, nil, err
	}
	elems := make([]*kv.Elem[kv.OP], 0, elemCap)
	readKeys := [][]byte{fskeys.InodeKey(inode), fskeys.HomeKey(inode)}
	var delta usageDelta
	for idx := first; idx <= last; idx++ {
		chunkKey := fskeys.ChunkKey(meta.HomeSlot, inode, idx)
		chunkStart := idx * chunkSize
		chunkEnd := saturatingAddUint64(chunkStart, chunkSize)
		writeStart := max(offset, chunkStart)
		writeEnd := min(end, chunkEnd)
		srcStart, err := checkedInt(writeStart - offset)
		if err != nil {
			return nil, nil, err
		}
		srcEnd, err := checkedInt(writeEnd - offset)
		if err != nil {
			return nil, nil, err
		}
		fullChunkWrite := writeStart == chunkStart && writeEnd == chunkEnd
		oldLen, value, readChunk, err := s.writeChunkValue(
			ctx, ts, chunkKey, chunkLen, fullChunkWrite, data, srcStart, srcEnd, writeStart, chunkStart,
		)
		if err != nil {
			return nil, nil, err
		}
		if readChunk {
			readKeys = append(readKeys, chunkKey)
		}
		delta = delta.merge(byteLenDelta(oldLen, uint64(len(value))))
		if len(value) == 0 {
			elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: chunkKey})
		} else {
			elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Put, Key: chunkKey, Value: value})
		}
	}
	return s.finishWritePlan(ctx, meta, ts, end, elems, readKeys, delta)
}

func (s *Service) finishWritePlan(ctx context.Context, meta *InodeMeta, ts, end uint64, elems []*kv.Elem[kv.OP], readKeys [][]byte, delta usageDelta) ([]*kv.Elem[kv.OP], [][]byte, error) {
	if end > meta.Size {
		meta.Size = end
	}
	meta.MtimeNsec = s.now().UnixNano()
	meta.CtimeNsec = meta.MtimeNsec
	elem, err := putElem(fskeys.InodeKey(meta.Inode), meta)
	if err != nil {
		return nil, nil, err
	}
	elems = append(elems, elem)
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return nil, nil, err
	}
	return elems, readKeys, nil
}

func (s *Service) writeChunkValue(
	ctx context.Context,
	ts uint64,
	chunkKey []byte,
	chunkLen int,
	fullChunkWrite bool,
	data []byte,
	srcStart int,
	srcEnd int,
	writeStart uint64,
	chunkStart uint64,
) (uint64, []byte, bool, error) {
	raw, getErr := s.store.GetAt(ctx, chunkKey, ts)
	if getErr != nil && !errors.Is(getErr, store.ErrKeyNotFound) {
		return 0, nil, false, errors.Wrap(getErr, "filesystem read chunk for write")
	}
	s.observeReadKey(ctx, chunkKey)
	oldLen := uint64(len(raw))
	if fullChunkWrite {
		return oldLen, trimChunk(data[srcStart:srcEnd]), false, nil
	}
	chunk := make([]byte, chunkLen)
	copy(chunk, raw)
	dstStart, err := checkedInt(writeStart - chunkStart)
	if err != nil {
		return 0, nil, false, err
	}
	copy(chunk[dstStart:dstStart+(srcEnd-srcStart)], data[srcStart:srcEnd])
	return oldLen, trimChunk(chunk), true, nil
}

//nolint:cyclop // Truncate keeps sparse growth, tail rewrite, epoch fence, usage, and paged deletion in one operation.
func (s *Service) Truncate(ctx context.Context, inode uint64, size uint64) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return err
	}
	if meta.Type == TypeDirectory {
		return ErrIsDir
	}
	err = s.ensureActiveHomeAt(ctx, meta, ts)
	s.observeHomeRead(ctx, inode, err)
	if err != nil {
		return err
	}
	ts, meta, _, err = s.cleanupStaleChunksBeforeSizeChange(ctx, inode, meta)
	if err != nil {
		return err
	}
	chunkSize := meta.effectiveChunkSize(s.chunkSize)
	elems := make([]*kv.Elem[kv.OP], 0)
	readKeys := [][]byte{fskeys.InodeKey(inode), fskeys.HomeKey(inode)}
	var delta usageDelta
	var chunkDeletes *chunkDeletePlan
	if size < meta.Size {
		truncateElems, truncateReads, truncateDelta, plan, err := s.truncateChunkElems(ctx, meta, ts, size, chunkSize)
		if err != nil {
			return err
		}
		elems = append(elems, truncateElems...)
		readKeys = append(readKeys, truncateReads...)
		delta = delta.merge(truncateDelta)
		chunkDeletes = plan
	}
	now := s.now().UnixNano()
	meta.Size = size
	meta.MtimeNsec = now
	meta.CtimeNsec = now
	elem, err := putElem(fskeys.InodeKey(inode), meta)
	if err != nil {
		return err
	}
	elems = append(elems, elem)
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		return s.translateHomeConflict(ctx, meta, err)
	}
	return s.finishCommittedChunkDeletes(ctx, chunkDeletes)
}

func (s *Service) Unlink(ctx context.Context, parent uint64, name []byte) error {
	return s.retryDefinitiveMutation(ctx, func(ctx context.Context) error {
		return s.unlinkWithIntent(ctx, parent, name, false)
	})
}

func (s *Service) Rmdir(ctx context.Context, parent uint64, name []byte) error {
	return s.retryDefinitiveMutation(ctx, func(ctx context.Context) error {
		return s.unlinkWithIntent(ctx, parent, name, true)
	})
}

func (s *Service) Rename(ctx context.Context, oldParent uint64, oldName []byte, newParent uint64, newName []byte) error {
	return s.retryDefinitiveMutation(ctx, func(ctx context.Context) error {
		return s.renameOnce(ctx, oldParent, oldName, newParent, newName)
	})
}

func (s *Service) retryDefinitiveMutation(ctx context.Context, mutate func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, writeConflictRetryBudget)
	defer cancel()
	for attempt := range writeConflictRetryLimit {
		err := mutate(ctx)
		if !isDefinitiveWriteConflict(err) {
			return err
		}
		if attempt == writeConflictRetryLimit-1 {
			return ErrContentionLimit
		}
		if err := waitWriteConflictRetry(ctx, attempt); err != nil {
			return err
		}
	}
	return ErrContentionLimit
}

//nolint:cyclop // Rename maps filesystem replace/error semantics into one atomic directory update.
func (s *Service) renameOnce(ctx context.Context, oldParent uint64, oldName []byte, newParent uint64, newName []byte) error {
	if oldParent != newParent {
		return ErrCrossDevice
	}
	if err := validateName(oldName); err != nil {
		return err
	}
	if err := validateName(newName); err != nil {
		return err
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	parentMeta, err := s.inodeAt(ctx, oldParent, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(oldParent), err)
	if err != nil {
		return err
	}
	if parentMeta.Type != TypeDirectory {
		return ErrNotDir
	}
	oldEntry, err := s.dirEntryAt(ctx, oldParent, oldName, ts)
	s.observeReadResult(ctx, fskeys.DirEntryKey(oldParent, oldName), err)
	if err != nil {
		return err
	}
	if bytes.Equal(oldName, newName) {
		return nil
	}
	replacedMeta, err := s.renameReplacedFileMeta(ctx, oldParent, newName, oldEntry, ts)
	if err != nil {
		return err
	}
	now := s.now().UnixNano()
	parentMeta.MtimeNsec = now
	parentMeta.CtimeNsec = now
	newEntry := DirEntry{Inode: oldEntry.Inode, Type: oldEntry.Type}
	putNew, err := putElem(fskeys.DirEntryKey(oldParent, newName), newEntry)
	if err != nil {
		return err
	}
	putVersion, err := putElem(fskeys.DirVersionKey(oldParent), unixNsecVersion(now))
	if err != nil {
		return err
	}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: fskeys.DirEntryKey(oldParent, oldName)},
		putNew,
		putVersion,
	}
	readKeys := [][]byte{
		fskeys.InodeKey(oldParent),
		fskeys.DirEntryKey(oldParent, oldName),
		fskeys.DirEntryKey(oldParent, newName),
	}
	var delta usageDelta
	var chunkDeletes *chunkDeletePlan
	replacedElems, replacedReads, replacedDelta, plan, err := s.renameTargetTxnParts(ctx, ts, parentMeta, replacedMeta, now)
	if err != nil {
		return err
	}
	elems = append(elems, replacedElems...)
	readKeys = append(readKeys, replacedReads...)
	delta = delta.merge(replacedDelta)
	chunkDeletes = plan
	putParent, err := putElem(fskeys.InodeKey(oldParent), parentMeta)
	if err != nil {
		return err
	}
	elems = append(elems, putParent)
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		return err
	}
	s.reclaimCommittedOrphanBestEffort(ctx, chunkDeletes)
	return nil
}

func (s *Service) renameTargetTxnParts(
	ctx context.Context,
	ts uint64,
	parentMeta *InodeMeta,
	replacedMeta *InodeMeta,
	now int64,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	if replacedMeta == nil {
		return nil, nil, usageDelta{}, nil, nil
	}
	if replacedMeta.Type == TypeDirectory {
		elems, reads, delta, err := s.rmdirTargetTxnParts(ctx, ts, parentMeta, replacedMeta)
		return elems, reads, delta, nil, err
	}
	err := s.ensureActiveHomeAt(ctx, replacedMeta, ts)
	s.observeHomeRead(ctx, replacedMeta.Inode, err)
	if err != nil {
		return nil, nil, usageDelta{}, nil, err
	}
	return s.unlinkFileTxnParts(ctx, ts, replacedMeta, now)
}

func (s *Service) rmdirTargetTxnParts(
	ctx context.Context,
	ts uint64,
	parentMeta *InodeMeta,
	meta *InodeMeta,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, error) {
	if err := s.ensureDirectoryEmpty(ctx, meta.Inode, ts); err != nil {
		return nil, nil, usageDelta{}, err
	}
	elems, readKeys, delta := unlinkDirectoryTxnParts(parentMeta, meta.Inode)
	return elems, readKeys, delta, nil
}

func (s *Service) renameReplacedFileMeta(
	ctx context.Context,
	parent uint64,
	name []byte,
	source DirEntry,
	ts uint64,
) (*InodeMeta, error) {
	replacedEntry, err := s.dirEntryAt(ctx, parent, name, ts)
	s.observeReadResult(ctx, fskeys.DirEntryKey(parent, name), err)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if err := validateRenameReplacement(source.Type, replacedEntry.Type); err != nil {
		return nil, err
	}
	if replacedEntry.Inode == source.Inode {
		return nil, nil
	}
	meta, err := s.inodeAt(ctx, replacedEntry.Inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(replacedEntry.Inode), err)
	if err != nil {
		return nil, err
	}
	if err := validateRenameReplacement(source.Type, meta.Type); err != nil {
		return nil, err
	}
	return meta, nil
}

func validateRenameReplacement(sourceType, targetType FileType) error {
	if sourceType == TypeDirectory {
		if targetType != TypeDirectory {
			return ErrNotDir
		}
		return nil
	}
	if targetType == TypeDirectory {
		return ErrIsDir
	}
	return nil
}

//nolint:cyclop // Readdir has explicit dot-entry and paginated-cookie state transitions.
func (s *Service) Readdir(ctx context.Context, inode uint64, cookie string, limit int) (ReaddirResult, error) {
	if limit <= 0 {
		return ReaddirResult{}, nil
	}
	if limit > maxScanPageSize {
		limit = maxScanPageSize
	}
	state, err := s.readdirState(ctx, cookie)
	if err != nil {
		return ReaddirResult{}, err
	}
	return s.readdirWithRefresh(ctx, inode, cookie != "", state, limit)
}

func (s *Service) readdirWithRefresh(
	ctx context.Context,
	inode uint64,
	fromCookie bool,
	state readdirCookie,
	limit int,
) (ReaddirResult, error) {
	baseState := state
	refreshed := false
	for {
		result, err := s.readdirAt(ctx, inode, baseState, limit)
		if err == nil {
			return result, nil
		}
		if !fromCookie || refreshed || !errors.Is(err, store.ErrReadTSCompacted) {
			return ReaddirResult{}, err
		}
		if err := s.refreshReaddirState(ctx, &baseState); err != nil {
			return ReaddirResult{}, err
		}
		refreshed = true
	}
}

func (s *Service) readdirAt(ctx context.Context, inode uint64, state readdirCookie, limit int) (ReaddirResult, error) {
	meta, err := s.inodeAt(ctx, inode, state.ReadTS)
	if err == nil || errors.Is(err, ErrNotFound) {
		s.observeReadKey(ctx, fskeys.InodeKey(inode))
	}
	if err != nil {
		return ReaddirResult{}, err
	}
	if meta.Type != TypeDirectory {
		return ReaddirResult{}, ErrNotDir
	}
	result := ReaddirResult{Entries: make([]Dirent, 0, limit)}
	s.appendDotEntries(inode, meta.Parent, &state, limit, &result)
	if len(result.Entries) < limit {
		if err := s.appendDirectoryEntries(ctx, inode, &state, limit-len(result.Entries), &result); err != nil {
			return ReaddirResult{}, err
		}
	}
	if len(result.Entries) == limit {
		next, err := encodeReaddirCookie(state)
		if err != nil {
			return ReaddirResult{}, err
		}
		result.NextCookie = next
	}
	return result, nil
}

func (s *Service) appendDotEntries(inode uint64, parent uint64, state *readdirCookie, limit int, result *ReaddirResult) {
	for state.Dot < directoryInitialNlink && len(result.Entries) < limit {
		if state.Dot == 0 {
			result.Entries = append(result.Entries, Dirent{Name: []byte("."), Inode: inode, Type: TypeDirectory})
		} else {
			result.Entries = append(result.Entries, Dirent{Name: []byte(".."), Inode: parent, Type: TypeDirectory})
		}
		state.Dot++
	}
}

func (s *Service) Flush(context.Context, uint64, uint64) error {
	return nil
}

func (s *Service) Fsync(ctx context.Context, inode uint64, _ uint64, _ bool) error {
	_, err := s.GetAttr(ctx, inode)
	return err
}

func (s *Service) Release(ctx context.Context, inode uint64, fh uint64, clientID []byte) error {
	return s.retryDefinitiveMutation(ctx, func(ctx context.Context) error {
		return s.releaseOnce(ctx, inode, fh, clientID)
	})
}

func (s *Service) releaseOnce(ctx context.Context, inode uint64, fh uint64, clientID []byte) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	refKey := fskeys.RefKey(inode, clientID, fh)
	elems, readKeys, delta, chunkDeletes, _, err := s.releaseRefTxnParts(ctx, ts, inode, refKey)
	if err != nil {
		return err
	}
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return err
	}
	if _, err := s.dispatchTxnWithPrimaryPolicy(ctx, ts, elems, readKeys, false, refKey); err != nil {
		return err
	}
	s.reclaimCommittedOrphanBestEffort(ctx, chunkDeletes)
	return nil
}

func (s *Service) releaseRefTxnParts(
	ctx context.Context,
	ts uint64,
	inode uint64,
	refKey []byte,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, bool, error) {
	elems := []*kv.Elem[kv.OP]{{Op: kv.Del, Key: refKey}}
	readKeys := [][]byte{refKey, fskeys.InodeKey(inode)}
	meta, err := s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return elems, readKeys, usageDelta{}, nil, false, nil
		}
		return nil, nil, usageDelta{}, nil, false, err
	}
	hasOther, refReads, err := s.hasOtherOpenRefs(ctx, inode, ts, refKey)
	if err != nil {
		return nil, nil, usageDelta{}, nil, false, err
	}
	readKeys = append(readKeys, refReads...)
	if !meta.Orphaned || meta.Nlink != 0 || hasOther {
		return elems, readKeys, usageDelta{}, nil, false, nil
	}
	gcElems, gcReads, delta, plan, err := s.gcFileElems(ctx, meta, ts)
	if err != nil {
		return nil, nil, usageDelta{}, nil, false, err
	}
	elems = append(elems, gcElems...)
	readKeys = append(readKeys, gcReads...)
	return elems, readKeys, delta, plan, true, nil
}

func (s *Service) StatFS(ctx context.Context, _ uint64) (StatFS, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return StatFS{}, err
	}
	usage, err := s.usageAt(ctx, ts)
	if err != nil {
		return StatFS{}, err
	}
	return StatFS{
		ChunkSize: s.chunkSize,
		Files:     usage.Files,
		FreeFiles: freeAfterUsed(s.maxFiles, usage.Files, math.MaxUint64),
		Capacity:  s.capacity,
		Free:      freeAfterUsed(s.capacity, usage.Bytes, math.MaxUint64),
	}, nil
}

type statFSUsage struct {
	files uint64
	bytes uint64
}

func (s *Service) statFSUsage(ctx context.Context, ts uint64) (statFSUsage, error) {
	files, err := s.countVisiblePrefix(ctx, fskeys.InodeAllPrefix(), ts)
	if err != nil {
		return statFSUsage{}, errors.Wrap(err, "filesystem count inodes")
	}
	bytes, err := s.sumVisibleValueBytes(ctx, fskeys.ChunkAllPrefix(), ts)
	if err != nil {
		return statFSUsage{}, errors.Wrap(err, "filesystem sum chunk bytes")
	}
	return statFSUsage{files: files, bytes: bytes}, nil
}

func (s *Service) usageAt(ctx context.Context, ts uint64) (FSUsage, error) {
	usage := FSUsage{}
	found := false
	raw, err := s.store.GetAt(ctx, fskeys.UsageKey(), ts)
	if err == nil {
		usage, err = decodeJSON[FSUsage](raw)
		if err != nil {
			return FSUsage{}, err
		}
		found = true
	}
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return FSUsage{}, errors.Wrap(err, "filesystem read usage")
	}
	counter, routedFound, err := s.routedUsageCounterAt(ctx, ts)
	if err != nil {
		return FSUsage{}, err
	}
	if routedFound {
		if err := usage.applyRoutedCounter(counter); err != nil {
			return FSUsage{}, err
		}
		found = true
	}
	if found {
		return usage, nil
	}
	scanned, err := s.statFSUsage(ctx, ts)
	if err != nil {
		return FSUsage{}, err
	}
	return FSUsage{Files: scanned.files, Bytes: scanned.bytes}, nil
}

func (s *Service) routedUsageCounterAt(ctx context.Context, ts uint64) (routedFSUsageCounter, bool, error) {
	var total routedFSUsageCounter
	found := false
	err := s.scanVisiblePrefix(ctx, fskeys.UsageRouteAllPrefix(), ts, func(pair *store.KVPair) error {
		counter, err := decodeJSON[routedFSUsageCounter](pair.Value)
		if err != nil {
			return err
		}
		found = true
		return total.merge(counter)
	})
	if err != nil {
		return routedFSUsageCounter{}, false, errors.Wrap(err, "filesystem read routed usage")
	}
	return total, found, nil
}

func (s *Service) appendUsageUpdate(
	ctx context.Context,
	ts uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	delta usageDelta,
) ([]*kv.Elem[kv.OP], [][]byte, error) {
	if delta.empty() {
		return elems, readKeys, nil
	}
	usageKey, ok := usageRouteKeyForTxn(elems, readKeys)
	if !ok {
		return nil, nil, ErrInvalid
	}
	counter, err := s.usageCounterAt(ctx, usageKey, ts)
	if err != nil {
		return nil, nil, err
	}
	if err := counter.apply(delta); err != nil {
		return nil, nil, err
	}
	elem, err := putElem(usageKey, counter)
	if err != nil {
		return nil, nil, err
	}
	return append(elems, elem), append(readKeys, usageKey), nil
}

func (s *Service) usageCounterAt(ctx context.Context, key []byte, ts uint64) (routedFSUsageCounter, error) {
	raw, err := s.store.GetAt(ctx, key, ts)
	if err == nil {
		return decodeJSON[routedFSUsageCounter](raw)
	}
	if errors.Is(err, store.ErrKeyNotFound) {
		return routedFSUsageCounter{}, nil
	}
	return routedFSUsageCounter{}, errors.Wrap(err, "filesystem read routed usage counter")
}

func usageRouteKeyForTxn(elems []*kv.Elem[kv.OP], readKeys [][]byte) ([]byte, bool) {
	if routeKey := usageRouteKeyFromElems(elems); routeKey != nil {
		return routeKey, true
	}
	for _, key := range readKeys {
		if routeKey := usageRouteKeyFromKey(key); routeKey != nil {
			return routeKey, true
		}
	}
	return nil, false
}

func usageRouteKeyFromElems(elems []*kv.Elem[kv.OP]) []byte {
	for _, elem := range elems {
		if elem == nil {
			continue
		}
		if routeKey := usageRouteKeyFromKey(elem.Key); routeKey != nil {
			return routeKey
		}
	}
	return nil
}

func usageRouteKeyFromKey(key []byte) []byte {
	if len(key) == 0 || bytes.Equal(key, fskeys.UsageKey()) || fskeys.IsUsageRouteKey(key) {
		return nil
	}
	return fskeys.UsageRouteKey(kv.RouteKey(key))
}

func (s *Service) dispatchUsageTxnAndDeleteChunks(
	ctx context.Context,
	ts uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	delta usageDelta,
	chunkDeletes *chunkDeletePlan,
) error {
	elems, readKeys, err := s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		return err
	}
	return s.finishCommittedChunkDeletes(ctx, chunkDeletes)
}

func (d usageDelta) empty() bool {
	return d.filesAdd == 0 && d.filesSub == 0 && d.bytesAdd == 0 && d.bytesSub == 0
}

func (d usageDelta) merge(other usageDelta) usageDelta {
	d.filesAdd += other.filesAdd
	d.filesSub += other.filesSub
	d.bytesAdd += other.bytesAdd
	d.bytesSub += other.bytesSub
	return d
}

func (c *routedFSUsageCounter) merge(other routedFSUsageCounter) error {
	var overflow bool
	c.FilesAdd, overflow = addUint64(c.FilesAdd, other.FilesAdd)
	if overflow {
		return ErrInvalid
	}
	c.FilesSub, overflow = addUint64(c.FilesSub, other.FilesSub)
	if overflow {
		return ErrInvalid
	}
	c.BytesAdd, overflow = addUint64(c.BytesAdd, other.BytesAdd)
	if overflow {
		return ErrInvalid
	}
	c.BytesSub, overflow = addUint64(c.BytesSub, other.BytesSub)
	if overflow {
		return ErrInvalid
	}
	return nil
}

func (c *routedFSUsageCounter) apply(delta usageDelta) error {
	return c.merge(routedFSUsageCounter{
		FilesAdd: delta.filesAdd,
		FilesSub: delta.filesSub,
		BytesAdd: delta.bytesAdd,
		BytesSub: delta.bytesSub,
	})
}

func (u *FSUsage) applyRoutedCounter(counter routedFSUsageCounter) error {
	var overflow bool
	files, overflow := addUint64(u.Files, counter.FilesAdd)
	if overflow {
		return ErrInvalid
	}
	bytes, overflow := addUint64(u.Bytes, counter.BytesAdd)
	if overflow {
		return ErrInvalid
	}
	if files < counter.FilesSub || bytes < counter.BytesSub {
		return ErrInvalid
	}
	u.Files = files - counter.FilesSub
	u.Bytes = bytes - counter.BytesSub
	return nil
}

func byteLenDelta(oldLen, newLen uint64) usageDelta {
	if newLen >= oldLen {
		return usageDelta{bytesAdd: newLen - oldLen}
	}
	return usageDelta{bytesSub: oldLen - newLen}
}

func (s *Service) countVisiblePrefix(ctx context.Context, prefix []byte, ts uint64) (uint64, error) {
	var count uint64
	err := s.scanVisiblePrefix(ctx, prefix, ts, func(*store.KVPair) error {
		count++
		return nil
	})
	return count, err
}

func (s *Service) sumVisibleValueBytes(ctx context.Context, prefix []byte, ts uint64) (uint64, error) {
	var total uint64
	err := s.scanVisiblePrefix(ctx, prefix, ts, func(pair *store.KVPair) error {
		next, overflow := addUint64(total, uint64(len(pair.Value)))
		if overflow {
			return ErrInvalid
		}
		total = next
		return nil
	})
	return total, err
}

func (s *Service) scanVisiblePrefix(
	ctx context.Context,
	prefix []byte,
	ts uint64,
	visit func(*store.KVPair) error,
) error {
	start := append([]byte(nil), prefix...)
	end := prefixEnd(prefix)
	for {
		s.markUnattributableReadForRange(start, end)
		page, err := s.store.ScanAt(ctx, start, end, statFSScanPageSize, ts)
		if err != nil {
			return errors.Wrap(err, "filesystem scan prefix")
		}
		if len(page) == 0 {
			return nil
		}
		for _, pair := range page {
			if err := visit(pair); err != nil {
				return err
			}
		}
		if len(page) < statFSScanPageSize {
			return nil
		}
		start = scanCursorAfter(page[len(page)-1].Key)
	}
}

func scanCursorAfter(key []byte) []byte {
	out := append([]byte(nil), key...)
	return append(out, 0)
}

func freeAfterUsed(total uint64, used uint64, unknown uint64) uint64 {
	if total == 0 {
		return unknown
	}
	if used >= total {
		return 0
	}
	return total - used
}

func (s *Service) RefreshOpenHandleLease(ctx context.Context, inode uint64, fh uint64, clientID []byte) error {
	ctx, cancel := context.WithTimeout(ctx, writeConflictRetryBudget)
	defer cancel()
	for attempt := range writeConflictRetryLimit {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		err := s.refreshOpenHandleLeaseOnce(ctx, inode, fh, clientID)
		if !isDefinitiveWriteConflict(err) {
			return err
		}
		if attempt == writeConflictRetryLimit-1 {
			return ErrContentionLimit
		}
		if err := waitWriteConflictRetry(ctx, attempt); err != nil {
			return err
		}
	}
	return ErrContentionLimit
}

// OpenHandleLeaseTTL exposes the configured renewal budget to FUSE.
func (s *Service) OpenHandleLeaseTTL() time.Duration {
	return s.openLeaseTTL
}

// ValidateOpenHandleLease checks a handle without extending its lease.
func (s *Service) ValidateOpenHandleLease(ctx context.Context, inode uint64, fh uint64, clientID []byte) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	if _, err := s.inodeAt(ctx, inode, ts); err != nil {
		return err
	}
	lease, exists, err := s.openHandleLeaseAt(ctx, fskeys.RefKey(inode, clientID, fh), ts)
	if err != nil {
		return err
	}
	if !exists || lease.expired(s.now().UnixNano()) {
		return errors.WithStack(ErrNotFound)
	}
	return nil
}

func (s *Service) refreshOpenHandleLeaseOnce(ctx context.Context, inode uint64, fh uint64, clientID []byte) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	_, err = s.inodeAt(ctx, inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return err
	}
	refKey := fskeys.RefKey(inode, clientID, fh)
	_, err = s.store.GetAt(ctx, refKey, ts)
	if err == nil || errors.Is(err, store.ErrKeyNotFound) {
		s.observeReadKey(ctx, refKey)
	}
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return ErrNotFound
		}
		return errors.Wrap(err, "filesystem read open handle lease")
	}
	elem, err := s.refPutElem(inode, clientID, fh)
	if err != nil {
		return err
	}
	return s.dispatchTxn(ctx, ts, []*kv.Elem[kv.OP]{elem}, [][]byte{fskeys.InodeKey(inode), refKey})
}

func (s *Service) ReapExpiredOpenHandleLeases(ctx context.Context, limit int) (LeaseReapStats, error) {
	if limit <= 0 {
		limit = defaultLeaseReaperLimit
	}
	pageLimit := min(limit, maxScanPageSize)
	readTS, err := s.readTS(ctx)
	if err != nil {
		return LeaseReapStats{}, err
	}
	var stats LeaseReapStats
	reapedCount := 0
	nowNsec := s.now().UnixNano()
	err = s.scanOpenHandleLeasePages(ctx, readTS, pageLimit, func(pair *store.KVPair) (bool, error) {
		reaped, gcd, err := s.reapExpiredOpenHandleLease(ctx, pair, nowNsec)
		if err != nil {
			return false, err
		}
		if reaped {
			reapedCount++
			stats.ExpiredRefs++
		}
		if gcd {
			stats.OrphanedInodesGCed++
		}
		return reapedCount >= limit, nil
	})
	if err != nil {
		return stats, err
	}
	if remaining := limit - reapedCount; remaining > 0 {
		gcd, err := s.reapOrphanedInodes(ctx, remaining)
		if err != nil {
			return stats, err
		}
		stats.OrphanedInodesGCed += gcd
	}
	return stats, nil
}

func (s *Service) scanOpenHandleLeasePages(
	ctx context.Context,
	readTS uint64,
	pageLimit int,
	visit func(*store.KVPair) (bool, error),
) error {
	prefix := fskeys.RefAllPrefix()
	start := append([]byte(nil), prefix...)
	end := prefixEnd(prefix)
	for {
		pairs, err := s.store.ScanAt(ctx, start, end, pageLimit, readTS)
		if err != nil {
			return errors.Wrap(err, "filesystem scan open handle leases")
		}
		if len(pairs) == 0 {
			return nil
		}
		for _, pair := range pairs {
			stop, err := visit(pair)
			if err != nil {
				return err
			}
			if stop {
				return nil
			}
		}
		if len(pairs) < pageLimit {
			return nil
		}
		start = scanCursorAfter(pairs[len(pairs)-1].Key)
	}
}

func (s *Service) reapOrphanedInodes(ctx context.Context, limit int) (uint64, error) {
	if limit <= 0 {
		return 0, nil
	}
	readTS, err := s.readTS(ctx)
	if err != nil {
		return 0, err
	}
	pageLimit := min(limit, maxScanPageSize)
	prefix := fskeys.InodeAllPrefix()
	start := append([]byte(nil), prefix...)
	end := prefixEnd(prefix)
	var reaped uint64
	for {
		pairs, err := s.store.ScanAt(ctx, start, end, pageLimit, readTS)
		if err != nil {
			return reaped, errors.Wrap(err, "filesystem scan orphaned inodes")
		}
		if len(pairs) == 0 {
			return reaped, nil
		}
		var stop bool
		reaped, stop, err = s.reapOrphanedInodePage(ctx, pairs, reaped, uint64(limit))
		if err != nil || stop {
			return reaped, err
		}
		if len(pairs) < pageLimit {
			return reaped, nil
		}
		start = scanCursorAfter(pairs[len(pairs)-1].Key)
	}
}

func (s *Service) reapOrphanedInodePage(
	ctx context.Context,
	pairs []*store.KVPair,
	reaped uint64,
	limit uint64,
) (uint64, bool, error) {
	for _, pair := range pairs {
		done, err := s.reapOrphanedInodePair(ctx, pair)
		if err != nil {
			return reaped, false, err
		}
		if done {
			reaped++
			if reaped >= limit {
				return reaped, true, nil
			}
		}
	}
	return reaped, false, nil
}

func (s *Service) reapOrphanedInodePair(ctx context.Context, pair *store.KVPair) (bool, error) {
	meta, err := decodeJSON[InodeMeta](pair.Value)
	if err != nil {
		return false, err
	}
	return s.reapOrphanedInode(ctx, meta.Inode)
}

func (s *Service) reapOrphanedInode(ctx context.Context, inode uint64) (bool, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return false, err
	}
	meta, err := s.inodeAt(ctx, inode, ts)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	if meta.Type != TypeFile || !meta.Orphaned || meta.Nlink != 0 {
		return false, nil
	}
	hasRefs, _, err := s.openRefReadKeys(ctx, meta.Inode, ts)
	if err != nil {
		return false, err
	}
	if hasRefs {
		return false, nil
	}
	plan := &chunkDeletePlan{
		homeSlot:       meta.HomeSlot,
		inode:          meta.Inode,
		start:          fskeys.ChunkPrefix(meta.HomeSlot, meta.Inode),
		chunkSize:      meta.effectiveChunkSize(s.chunkSize),
		finalizeOrphan: true,
	}
	if err := s.deleteChunkPages(ctx, plan); err != nil {
		return false, err
	}
	return s.finalizeOrphanedFileGC(ctx, plan)
}

func (s *Service) reapExpiredOpenHandleLease(
	ctx context.Context,
	pair *store.KVPair,
	nowNsec int64,
) (bool, bool, error) {
	if err := ctx.Err(); err != nil {
		return false, false, errors.WithStack(err)
	}
	lease, err := decodeJSON[OpenHandleLease](pair.Value)
	if err != nil {
		return false, false, err
	}
	if !lease.expired(nowNsec) {
		return false, false, nil
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return false, false, err
	}
	current, ok, err := s.openHandleLeaseAt(ctx, pair.Key, ts)
	if err != nil {
		return false, false, err
	}
	if !ok || !current.expired(nowNsec) {
		return false, false, nil
	}
	elems, readKeys, delta, chunkDeletes, gcd, err := s.releaseRefTxnParts(ctx, ts, current.Inode, pair.Key)
	if err != nil {
		return false, false, err
	}
	if err := s.dispatchUsageTxnAndDeleteChunks(ctx, ts, elems, readKeys, delta, chunkDeletes); err != nil {
		return false, false, err
	}
	return true, gcd, nil
}

func (l OpenHandleLease) expired(nowNsec int64) bool {
	return l.ExpiresNsec != 0 && l.ExpiresNsec <= nowNsec
}

func (m InodeMeta) Stat() Stat {
	return Stat{
		Inode:      m.Inode,
		Generation: m.Generation,
		Type:       m.Type,
		Mode:       m.Mode,
		UID:        m.UID,
		GID:        m.GID,
		Size:       m.Size,
		Nlink:      m.Nlink,
		AtimeNsec:  m.AtimeNsec,
		MtimeNsec:  m.MtimeNsec,
		CtimeNsec:  m.CtimeNsec,
	}
}

//nolint:cyclop // createNode handles common file/dir create metadata and optional open semantics.
func (s *Service) createNode(
	ctx context.Context,
	parent uint64,
	name []byte,
	typ FileType,
	opts CreateOptions,
	intentKey []byte,
) (CreateResult, error) {
	if err := validateName(name); err != nil {
		return CreateResult{}, err
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return CreateResult{}, err
	}
	parentMeta, err := s.inodeAt(ctx, parent, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(parent), err)
	if err != nil {
		return CreateResult{}, err
	}
	if parentMeta.Type != TypeDirectory {
		return CreateResult{}, ErrNotDir
	}
	_, err = s.dirEntryAt(ctx, parent, name, ts)
	s.observeReadResult(ctx, fskeys.DirEntryKey(parent, name), err)
	if err == nil {
		return CreateResult{}, ErrExists
	} else if !errors.Is(err, ErrNotFound) {
		return CreateResult{}, err
	}
	inode, err := s.allocateInode(ctx, ts)
	if err != nil {
		return CreateResult{}, err
	}
	now := s.now().UnixNano()
	homeSlot := s.homeSlot(inode)
	nlink := fileInitialNlink
	if typ == TypeDirectory {
		nlink = directoryInitialNlink
		parentMeta.Nlink++
	}
	meta := InodeMeta{
		Inode:      inode,
		Parent:     parent,
		Type:       typ,
		Mode:       opts.Mode,
		UID:        opts.UID,
		GID:        opts.GID,
		AtimeNsec:  now,
		MtimeNsec:  now,
		CtimeNsec:  now,
		ChunkSize:  s.chunkSize,
		HomeSlot:   homeSlot,
		Epoch:      initialEpoch,
		Nlink:      nlink,
		Generation: defaultGeneration,
	}
	parentMeta.MtimeNsec = now
	parentMeta.CtimeNsec = now
	home := Home{HomeSlot: homeSlot, State: HomeStateActive, Epoch: initialEpoch}
	entry := DirEntry{Inode: inode, Type: typ}
	elems, err := putElems(
		jsonPut(fskeys.InodeKey(inode), meta),
		jsonPut(fskeys.HomeKey(inode), home),
		jsonPut(fskeys.DirEntryKey(parent, name), entry),
		jsonPut(fskeys.InodeKey(parent), parentMeta),
		jsonPut(fskeys.DirVersionKey(parent), unixNsecVersion(now)),
	)
	if err != nil {
		return CreateResult{}, err
	}
	var fh uint64
	if len(opts.ClientID) > 0 {
		fh, err = s.allocID()
		if err != nil {
			return CreateResult{}, err
		}
		elem, err := s.refPutElem(inode, opts.ClientID, fh)
		if err != nil {
			return CreateResult{}, err
		}
		elems = append(elems, elem)
	}
	readKeys := [][]byte{
		fskeys.InodeKey(parent),
		fskeys.DirEntryKey(parent, name),
		fskeys.InodeKey(inode),
	}
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, usageDelta{filesAdd: 1})
	if err != nil {
		return CreateResult{}, err
	}
	if len(intentKey) > 0 {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: append([]byte(nil), intentKey...)})
		readKeys = append(readKeys, append([]byte(nil), intentKey...))
	}
	err = s.dispatchTxn(ctx, ts, elems, readKeys)
	if err != nil {
		return CreateResult{}, err
	}
	return CreateResult{Inode: inode, FH: fh, Stat: meta.Stat()}, nil
}

type unlinkPlan struct {
	elems    []*kv.Elem[kv.OP]
	readKeys [][]byte
	cleanup  *chunkDeletePlan
}

func (s *Service) unlink(ctx context.Context, parent uint64, name []byte, directory bool, intentKey []byte) error {
	if err := validateName(name); err != nil {
		return err
	}
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	plan, err := s.planUnlink(ctx, ts, parent, name, directory, intentKey)
	if err != nil {
		return err
	}
	if err := s.dispatchTxn(ctx, ts, plan.elems, plan.readKeys); err != nil {
		return err
	}
	s.reclaimCommittedOrphanBestEffort(ctx, plan.cleanup)
	return nil
}

// planUnlink observes the namespace at ts. Chunk reclamation must wait
// until the caller commits the complete namespace mutation.
func (s *Service) planUnlink(ctx context.Context, ts, parent uint64, name []byte, directory bool, intentKey []byte) (unlinkPlan, error) {
	parentMeta, err := s.inodeAt(ctx, parent, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(parent), err)
	if err != nil {
		return unlinkPlan{}, err
	}
	if parentMeta.Type != TypeDirectory {
		return unlinkPlan{}, ErrNotDir
	}
	target, err := s.readUnlinkTarget(ctx, ts, parent, name, directory)
	if err != nil {
		return unlinkPlan{}, err
	}
	now := s.now().UnixNano()
	parentMeta.MtimeNsec, parentMeta.CtimeNsec = now, now
	nodeElems, nodeReads, delta, cleanup, err := s.unlinkNodeTxnParts(ctx, ts, parentMeta, target, directory, now)
	if err != nil {
		return unlinkPlan{}, err
	}
	parentElems, err := unlinkParentEffects(parent, parentMeta, now)
	if err != nil {
		return unlinkPlan{}, err
	}
	elems := append([]*kv.Elem[kv.OP]{{Op: kv.Del, Key: fskeys.DirEntryKey(parent, name)}}, nodeElems...)
	elems = append(elems, parentElems...)
	readKeys := append([][]byte{fskeys.InodeKey(parent), fskeys.DirEntryKey(parent, name), fskeys.InodeKey(target.inode)}, nodeReads...)
	elems, readKeys, err = s.appendUsageUpdate(ctx, ts, elems, readKeys, delta)
	if err != nil {
		return unlinkPlan{}, err
	}
	if len(intentKey) > 0 {
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: append([]byte(nil), intentKey...)})
		readKeys = append(readKeys, append([]byte(nil), intentKey...))
	}
	return unlinkPlan{elems: elems, readKeys: readKeys, cleanup: cleanup}, nil
}

// The directory entry identifies the row to delete. File link and orphan
// handling use the metadata read from that row.
type unlinkTarget struct {
	inode uint64
	meta  *InodeMeta
}

func (s *Service) readUnlinkTarget(ctx context.Context, ts, parent uint64, name []byte, directory bool) (unlinkTarget, error) {
	entry, err := s.dirEntryAt(ctx, parent, name, ts)
	s.observeReadResult(ctx, fskeys.DirEntryKey(parent, name), err)
	if err != nil {
		return unlinkTarget{}, err
	}
	meta, err := s.inodeAt(ctx, entry.Inode, ts)
	s.observeReadResult(ctx, fskeys.InodeKey(entry.Inode), err)
	if err != nil {
		return unlinkTarget{}, err
	}
	switch {
	case directory:
		if meta.Type != TypeDirectory {
			return unlinkTarget{}, ErrNotDir
		}
		if err := s.ensureDirectoryEmpty(ctx, entry.Inode, ts); err != nil {
			return unlinkTarget{}, err
		}
	case meta.Type == TypeDirectory:
		return unlinkTarget{}, ErrIsDir
	default:
		err := s.ensureActiveHomeAt(ctx, meta, ts)
		s.observeHomeRead(ctx, meta.Inode, err)
		if err != nil {
			return unlinkTarget{}, err
		}
	}
	return unlinkTarget{inode: entry.Inode, meta: meta}, nil
}

func (s *Service) unlinkNodeTxnParts(ctx context.Context, ts uint64, parent *InodeMeta, target unlinkTarget, directory bool, now int64) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	if !directory {
		return s.unlinkFileTxnParts(ctx, ts, target.meta, now)
	}
	elems, readKeys, delta := unlinkDirectoryTxnParts(parent, target.inode)
	return elems, readKeys, delta, nil, nil
}

func unlinkDirectoryTxnParts(parentMeta *InodeMeta, inode uint64) ([]*kv.Elem[kv.OP], [][]byte, usageDelta) {
	if parentMeta.Nlink > fileInitialNlink {
		parentMeta.Nlink--
	}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: fskeys.InodeKey(inode)},
		{Op: kv.Del, Key: fskeys.HomeKey(inode)},
		{Op: kv.Del, Key: fskeys.DirVersionKey(inode)},
	}
	readKeys := [][]byte{
		fskeys.HomeKey(inode),
		fskeys.DirVersionKey(inode),
	}
	return elems, readKeys, usageDelta{filesSub: 1}
}

func (s *Service) reclaimCommittedOrphanBestEffort(ctx context.Context, plan *chunkDeletePlan) {
	// The namespace mutation is already committed. An unfinished orphan remains
	// discoverable by the lease reaper, so cleanup failure must not turn the
	// visible rename or unlink into a failed operation that cannot be retried.
	_ = s.finishCommittedChunkDeletes(ctx, plan)
}

func (s *Service) unlinkFileTxnParts(
	ctx context.Context,
	ts uint64,
	meta *InodeMeta,
	now int64,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	homeKey := fskeys.HomeKey(meta.Inode)
	if meta.Nlink > 0 {
		meta.Nlink--
	}
	if meta.Nlink != 0 {
		elems, err := s.putUnlinkedFileMeta(meta, now)
		return elems, [][]byte{homeKey}, usageDelta{}, nil, err
	}
	refPrefix := fskeys.RefPrefix(meta.Inode)
	s.markUnattributableReadForRange(refPrefix, prefixEnd(refPrefix))
	hasRefs, refReads, err := s.openRefReadKeys(ctx, meta.Inode, ts)
	if err != nil {
		return nil, nil, usageDelta{}, nil, err
	}
	if !hasRefs {
		chunkPrefix := fskeys.ChunkPrefix(meta.HomeSlot, meta.Inode)
		s.markUnattributableReadForRange(chunkPrefix, prefixEnd(chunkPrefix))
		gcElems, gcReads, delta, plan, err := s.gcFileElems(ctx, meta, ts)
		if err != nil {
			return nil, nil, usageDelta{}, nil, err
		}
		return gcElems, append(refReads, gcReads...), delta, plan, nil
	}
	meta.Orphaned = true
	elems, err := s.putUnlinkedFileMeta(meta, now)
	return elems, append(refReads, homeKey), usageDelta{}, nil, err
}

func (s *Service) putUnlinkedFileMeta(
	meta *InodeMeta,
	now int64,
) ([]*kv.Elem[kv.OP], error) {
	if meta.Nlink != 0 {
		meta.Orphaned = false
	}
	meta.CtimeNsec = now
	elem, err := putElem(fskeys.InodeKey(meta.Inode), meta)
	if err != nil {
		return nil, err
	}
	return []*kv.Elem[kv.OP]{elem}, nil
}

func (s *Service) truncateChunkElems(
	ctx context.Context,
	meta *InodeMeta,
	ts uint64,
	size uint64,
	chunkSize uint64,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	if meta.Size == 0 {
		return nil, nil, usageDelta{}, nil, nil
	}
	oldLast := (meta.Size - 1) / chunkSize
	deleteFrom := size / chunkSize
	var elems []*kv.Elem[kv.OP]
	var readKeys [][]byte
	var delta usageDelta
	var plan *chunkDeletePlan
	if size > 0 && size%chunkSize != 0 {
		tailIndex := size / chunkSize
		tailElems, tailReads, tailDelta, err := s.truncateTailChunkElems(ctx, meta, ts, tailIndex, size%chunkSize)
		if err != nil {
			return nil, nil, usageDelta{}, nil, err
		}
		elems = append(elems, tailElems...)
		readKeys = append(readKeys, tailReads...)
		delta = delta.merge(tailDelta)
		deleteFrom = tailIndex + 1
	}
	if deleteFrom <= oldLast {
		deleteElems, deleteReads, deleteDelta, deletePlan, err := s.truncateDeletedChunkElems(ctx, meta, ts, deleteFrom, chunkSize)
		if err != nil {
			return nil, nil, usageDelta{}, nil, err
		}
		elems = append(elems, deleteElems...)
		readKeys = append(readKeys, deleteReads...)
		delta = delta.merge(deleteDelta)
		plan = deletePlan
	}
	return elems, readKeys, delta, plan, nil
}

func (s *Service) truncateTailChunkElems(
	ctx context.Context,
	meta *InodeMeta,
	ts uint64,
	tailIndex uint64,
	tailKeep uint64,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, error) {
	keepLen, err := checkedInt(tailKeep)
	if err != nil {
		return nil, nil, usageDelta{}, err
	}
	tailKey := fskeys.ChunkKey(meta.HomeSlot, meta.Inode, tailIndex)
	raw, err := s.store.GetAt(ctx, tailKey, ts)
	if err == nil || errors.Is(err, store.ErrKeyNotFound) {
		s.observeReadKey(ctx, tailKey)
	}
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, [][]byte{tailKey}, usageDelta{}, nil
		}
		return nil, nil, usageDelta{}, errors.Wrap(err, "filesystem read truncate tail chunk")
	}
	keep := min(len(raw), keepLen)
	tail := trimChunk(raw[:keep])
	delta := byteLenDelta(uint64(len(raw)), uint64(len(tail)))
	if len(tail) == 0 {
		return []*kv.Elem[kv.OP]{{Op: kv.Del, Key: tailKey}}, [][]byte{tailKey}, delta, nil
	}
	return []*kv.Elem[kv.OP]{{Op: kv.Put, Key: tailKey, Value: tail}}, [][]byte{tailKey}, delta, nil
}

func (s *Service) truncateDeletedChunkElems(
	ctx context.Context,
	meta *InodeMeta,
	ts uint64,
	deleteFrom uint64,
	chunkSize uint64,
) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	start := fskeys.ChunkKey(meta.HomeSlot, meta.Inode, deleteFrom)
	page, err := s.scanExistingChunkPage(ctx, meta.HomeSlot, meta.Inode, ts, start, chunkDeleteTxnPageSize+1)
	if err != nil {
		return nil, nil, usageDelta{}, nil, errors.Wrap(err, "filesystem scan truncate deleted chunks")
	}
	s.markUnattributableReadForRange(start, prefixEnd(fskeys.ChunkPrefix(meta.HomeSlot, meta.Inode)))
	page, plan := splitChunkDeletePage(page, chunkDeletePlan{
		homeSlot:        meta.HomeSlot,
		inode:           meta.Inode,
		chunkSize:       chunkSize,
		protectLiveSize: true,
	})
	elems, readKeys, delta := chunkDeleteTxnParts(page, nil)
	return elems, readKeys, delta, plan, nil
}

func (s *Service) gcFileElems(ctx context.Context, meta *InodeMeta, ts uint64) ([]*kv.Elem[kv.OP], [][]byte, usageDelta, *chunkDeletePlan, error) {
	page, err := s.scanExistingChunkPage(ctx, meta.HomeSlot, meta.Inode, ts, fskeys.ChunkPrefix(meta.HomeSlot, meta.Inode), chunkDeleteTxnPageSize+1)
	if err != nil {
		return nil, nil, usageDelta{}, nil, errors.Wrap(err, "filesystem scan gc chunks")
	}
	page, plan := splitChunkDeletePage(page, chunkDeletePlan{
		homeSlot:       meta.HomeSlot,
		inode:          meta.Inode,
		chunkSize:      meta.effectiveChunkSize(s.chunkSize),
		finalizeOrphan: true,
	})
	deleteElems, deleteReads, deleteDelta := chunkDeleteTxnParts(page, nil)
	if plan != nil {
		orphan := *meta
		orphan.Nlink = 0
		orphan.Orphaned = true
		elem, err := putElem(fskeys.InodeKey(meta.Inode), &orphan)
		if err != nil {
			return nil, nil, usageDelta{}, nil, err
		}
		elems := []*kv.Elem[kv.OP]{elem}
		elems = append(elems, deleteElems...)
		readKeys := [][]byte{fskeys.InodeKey(meta.Inode), fskeys.HomeKey(meta.Inode), fskeys.RefFenceKey(meta.Inode)}
		readKeys = append(readKeys, deleteReads...)
		return elems, readKeys, deleteDelta, plan, nil
	}
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: fskeys.InodeKey(meta.Inode)},
		{Op: kv.Del, Key: fskeys.HomeKey(meta.Inode)},
		{Op: kv.Del, Key: fskeys.RefFenceKey(meta.Inode)},
	}
	readKeys := [][]byte{fskeys.InodeKey(meta.Inode), fskeys.HomeKey(meta.Inode), fskeys.RefFenceKey(meta.Inode)}
	delta := usageDelta{filesSub: 1}
	elems = append(elems, deleteElems...)
	readKeys = append(readKeys, deleteReads...)
	delta = delta.merge(deleteDelta)
	return elems, readKeys, delta, plan, nil
}

func (s *Service) scanExistingChunkPage(
	ctx context.Context,
	homeSlot uint64,
	inode uint64,
	ts uint64,
	start []byte,
	limit int,
) ([]*store.KVPair, error) {
	prefix := fskeys.ChunkPrefix(homeSlot, inode)
	if bytes.Compare(start, prefix) < 0 || !bytes.HasPrefix(start, prefix) {
		start = prefix
	}
	end := prefixEnd(prefix)
	if end != nil && bytes.Compare(start, end) >= 0 {
		return nil, nil
	}
	page, err := s.store.ScanAt(ctx, start, end, limit, ts)
	if err != nil {
		return nil, errors.Wrap(err, "filesystem scan existing chunk page")
	}
	return page, nil
}

func splitChunkDeletePage(page []*store.KVPair, plan chunkDeletePlan) ([]*store.KVPair, *chunkDeletePlan) {
	if len(page) <= chunkDeleteTxnPageSize {
		return page, nil
	}
	page = page[:chunkDeleteTxnPageSize]
	plan.start = scanCursorAfter(page[len(page)-1].Key)
	return page, &plan
}

func chunkDeleteTxnParts(page []*store.KVPair, readKeys [][]byte) ([]*kv.Elem[kv.OP], [][]byte, usageDelta) {
	elems := make([]*kv.Elem[kv.OP], 0, len(page))
	delta := usageDelta{}
	for _, pair := range page {
		delta = delta.merge(usageDelta{bytesSub: uint64(len(pair.Value))})
		elems = append(elems, &kv.Elem[kv.OP]{Op: kv.Del, Key: pair.Key})
		readKeys = append(readKeys, pair.Key)
	}
	return elems, readKeys, delta
}

func (s *Service) deleteChunkPages(ctx context.Context, plan *chunkDeletePlan) error {
	if plan == nil {
		return nil
	}
	start := append([]byte(nil), plan.start...)
	writeConflictRetries := 0
	for {
		next, done, writeConflict, err := s.deleteChunkPage(ctx, plan, start)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		if !writeConflict {
			writeConflictRetries = 0
		} else {
			writeConflictRetries++
			writeConflictRetries, err = handleChunkDeleteWriteConflict(ctx, plan, writeConflictRetries)
			if err != nil {
				return err
			}
		}
		start = next
	}
}

func (s *Service) deleteChunkPagesAndFinalize(ctx context.Context, plan *chunkDeletePlan) error {
	if plan == nil {
		return nil
	}
	if err := s.deleteChunkPages(ctx, plan); err != nil {
		return err
	}
	if !plan.finalizeOrphan {
		return nil
	}
	_, err := s.finalizeOrphanedFileGC(ctx, plan)
	return err
}

func (s *Service) finishCommittedChunkDeletes(ctx context.Context, plan *chunkDeletePlan) error {
	return s.deleteChunkPagesAndFinalize(context.WithoutCancel(ctx), plan)
}

func (s *Service) finalizeOrphanedFileGC(ctx context.Context, plan *chunkDeletePlan) (bool, error) {
	ts, meta, refReads, ok, err := s.orphanedFileGCState(ctx, plan)
	if err != nil || !ok {
		return false, err
	}
	hasChunks, err := s.orphanedFileHasChunks(ctx, meta, ts)
	if err != nil || hasChunks {
		return false, err
	}
	return s.dispatchFinalizeOrphanedFileGC(ctx, ts, meta, refReads)
}

func (s *Service) orphanedFileGCState(
	ctx context.Context,
	plan *chunkDeletePlan,
) (uint64, *InodeMeta, [][]byte, bool, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return 0, nil, nil, false, err
	}
	meta, err := s.inodeAt(ctx, plan.inode, ts)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return ts, nil, nil, false, nil
		}
		return 0, nil, nil, false, err
	}
	if meta.Type != TypeFile || !meta.Orphaned || meta.Nlink != 0 {
		return ts, nil, nil, false, nil
	}
	hasRefs, refReads, err := s.openRefReadKeys(ctx, meta.Inode, ts)
	if err != nil {
		return 0, nil, nil, false, err
	}
	if hasRefs {
		return ts, nil, nil, false, nil
	}
	return ts, meta, refReads, true, nil
}

func (s *Service) orphanedFileHasChunks(ctx context.Context, meta *InodeMeta, ts uint64) (bool, error) {
	page, err := s.scanExistingChunkPage(ctx, meta.HomeSlot, meta.Inode, ts, fskeys.ChunkPrefix(meta.HomeSlot, meta.Inode), 1)
	if err != nil {
		return false, errors.Wrap(err, "filesystem scan orphan chunks")
	}
	return len(page) != 0, nil
}

func (s *Service) dispatchFinalizeOrphanedFileGC(
	ctx context.Context,
	ts uint64,
	meta *InodeMeta,
	refReads [][]byte,
) (bool, error) {
	elems := []*kv.Elem[kv.OP]{
		{Op: kv.Del, Key: fskeys.InodeKey(meta.Inode)},
		{Op: kv.Del, Key: fskeys.HomeKey(meta.Inode)},
		{Op: kv.Del, Key: fskeys.RefFenceKey(meta.Inode)},
	}
	readKeys := [][]byte{fskeys.InodeKey(meta.Inode), fskeys.HomeKey(meta.Inode), fskeys.RefFenceKey(meta.Inode)}
	readKeys = append(readKeys, refReads...)
	elems, readKeys, err := s.appendUsageUpdate(ctx, ts, elems, readKeys, usageDelta{filesSub: 1})
	if err != nil {
		return false, err
	}
	if err := s.dispatchTxn(ctx, ts, elems, readKeys); err != nil {
		return false, err
	}
	return true, nil
}

func handleChunkDeleteWriteConflict(ctx context.Context, plan *chunkDeletePlan, retries int) (int, error) {
	if retries < chunkDeleteWriteConflictRetries {
		return retries, nil
	}
	if plan.protectLiveSize {
		return retries, errors.Wrap(store.ErrWriteConflict, "filesystem chunk delete retry limit reached")
	}
	if err := waitChunkDeleteRetry(ctx); err != nil {
		return 0, err
	}
	return 0, nil
}

func waitChunkDeleteRetry(ctx context.Context) error {
	timer := time.NewTimer(chunkDeleteWriteConflictBackoff)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "filesystem chunk delete retry wait")
	case <-timer.C:
		return nil
	}
}

func (s *Service) deleteChunksPastCurrentEOF(ctx context.Context, meta *InodeMeta) error {
	chunkSize := meta.effectiveChunkSize(s.chunkSize)
	start := fskeys.ChunkKey(meta.HomeSlot, meta.Inode, firstChunkIndexPastSize(meta.Size, chunkSize))
	return s.deleteChunkPages(ctx, &chunkDeletePlan{
		homeSlot:        meta.HomeSlot,
		inode:           meta.Inode,
		chunkSize:       chunkSize,
		start:           start,
		protectLiveSize: true,
	})
}

func (s *Service) cleanupStaleChunksBeforeSizeChange(
	ctx context.Context,
	inode uint64,
	meta *InodeMeta,
) (uint64, *InodeMeta, bool, error) {
	if err := s.deleteChunksPastCurrentEOF(ctx, meta); err != nil {
		return 0, nil, false, err
	}
	refreshedTS, err := s.readTS(ctx)
	if err != nil {
		return 0, nil, false, err
	}
	refreshedMeta, err := s.inodeAt(ctx, inode, refreshedTS)
	s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
	if err != nil {
		return 0, nil, false, err
	}
	if refreshedMeta.Type == TypeDirectory {
		return 0, nil, false, ErrIsDir
	}
	err = s.ensureActiveHomeAt(ctx, refreshedMeta, refreshedTS)
	s.observeHomeRead(ctx, inode, err)
	if err != nil {
		return 0, nil, false, err
	}
	return refreshedTS, refreshedMeta, true, nil
}

func (s *Service) deleteChunkPage(ctx context.Context, plan *chunkDeletePlan, start []byte) ([]byte, bool, bool, error) {
	ts, err := s.readTS(ctx)
	if err != nil {
		return nil, false, false, err
	}
	readKeys, adjustedStart, err := s.chunkDeletePlanReadKeys(ctx, plan, ts, start)
	if err != nil {
		return nil, false, false, err
	}
	page, err := s.scanExistingChunkPage(ctx, plan.homeSlot, plan.inode, ts, adjustedStart, chunkDeleteTxnPageSize+1)
	if err != nil {
		return nil, false, false, errors.Wrap(err, "filesystem scan chunk delete page")
	}
	if len(page) == 0 {
		return nil, true, false, nil
	}
	page, nextPlan := splitChunkDeletePage(page, *plan)
	elems, pageReads, delta := chunkDeleteTxnParts(page, readKeys)
	elems, pageReads, err = s.appendUsageUpdate(ctx, ts, elems, pageReads, delta)
	if err != nil {
		return nil, false, false, err
	}
	if err := s.dispatchTxn(ctx, ts, elems, pageReads); err != nil {
		if errors.Is(err, store.ErrWriteConflict) {
			return adjustedStart, false, true, nil
		}
		return nil, false, false, err
	}
	if nextPlan == nil {
		return nil, true, false, nil
	}
	return nextPlan.start, false, false, nil
}

func (s *Service) chunkDeletePlanReadKeys(
	ctx context.Context,
	plan *chunkDeletePlan,
	ts uint64,
	start []byte,
) ([][]byte, []byte, error) {
	if !plan.protectLiveSize {
		return nil, start, nil
	}
	inodeKey := fskeys.InodeKey(plan.inode)
	meta, err := s.inodeAt(ctx, plan.inode, ts)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, start, nil
		}
		return nil, nil, err
	}
	chunkSize := meta.effectiveChunkSize(plan.chunkSize)
	protectStart := fskeys.ChunkKey(plan.homeSlot, plan.inode, firstChunkIndexPastSize(meta.Size, chunkSize))
	if bytes.Compare(start, protectStart) < 0 {
		start = protectStart
	}
	return [][]byte{inodeKey}, start, nil
}

func firstChunkIndexPastSize(size uint64, chunkSize uint64) uint64 {
	if size == 0 {
		return 0
	}
	return (size-1)/chunkSize + 1
}

func (s *Service) appendDirectoryEntries(
	ctx context.Context,
	inode uint64,
	state *readdirCookie,
	limit int,
	result *ReaddirResult,
) error {
	prefix := fskeys.DirEntryPrefix(inode)
	start := prefix
	if len(state.LastName) > 0 {
		start = append(fskeys.DirEntryKey(inode, state.LastName), 0)
	}
	end := prefixEnd(prefix)
	s.markUnattributableReadForRange(start, end, fskeys.InodeKey(inode))
	pairs, err := s.store.ScanAt(ctx, start, end, limit, state.ReadTS)
	if err != nil {
		return errors.Wrap(err, "filesystem scan directory entries")
	}
	for _, pair := range pairs {
		name, ok := fskeys.DirEntryNameFromKey(inode, pair.Key)
		if !ok {
			continue
		}
		entry, err := decodeJSON[DirEntry](pair.Value)
		if err != nil {
			return err
		}
		result.Entries = append(result.Entries, Dirent{Name: name, Inode: entry.Inode, Type: entry.Type})
		state.LastName = name
	}
	return nil
}

func (s *Service) readdirState(ctx context.Context, cookie string) (readdirCookie, error) {
	if cookie == "" {
		ts, err := s.readTS(ctx)
		return readdirCookie{ReadTS: ts}, err
	}
	raw, err := base64.RawURLEncoding.DecodeString(cookie)
	if err != nil {
		return readdirCookie{}, ErrInvalid
	}
	var state readdirCookie
	if err := json.Unmarshal(raw, &state); err != nil {
		return readdirCookie{}, ErrInvalid
	}
	if state.ReadTS == 0 || state.Dot > directoryInitialNlink {
		return readdirCookie{}, ErrInvalid
	}
	return state, nil
}

func (s *Service) refreshReaddirState(ctx context.Context, state *readdirCookie) error {
	ts, err := s.readTS(ctx)
	if err != nil {
		return err
	}
	state.ReadTS = ts
	return nil
}

type readdirCookie struct {
	ReadTS   uint64 `json:"read_ts"`
	Dot      uint32 `json:"dot"`
	LastName []byte `json:"last_name,omitempty"`
}

func encodeReaddirCookie(state readdirCookie) (string, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return "", errors.Wrap(err, "filesystem encode readdir cookie")
	}
	return base64.RawURLEncoding.EncodeToString(raw), nil
}

func (s *Service) inodeAt(ctx context.Context, inode uint64, ts uint64) (*InodeMeta, error) {
	raw, err := s.store.GetAt(ctx, fskeys.InodeKey(inode), ts)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		return nil, errors.Wrap(err, "filesystem read inode")
	}
	meta, err := decodeJSON[InodeMeta](raw)
	if err != nil {
		return nil, err
	}
	return &meta, nil
}

func (s *Service) dirEntryAt(ctx context.Context, parent uint64, name []byte, ts uint64) (DirEntry, error) {
	raw, err := s.store.GetAt(ctx, fskeys.DirEntryKey(parent, name), ts)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return DirEntry{}, ErrNotFound
		}
		return DirEntry{}, errors.Wrap(err, "filesystem read dir entry")
	}
	return decodeJSON[DirEntry](raw)
}

func (s *Service) ensureDirectoryEmpty(ctx context.Context, inode uint64, ts uint64) error {
	pairs, err := s.store.ScanAt(ctx, fskeys.DirEntryPrefix(inode), prefixEnd(fskeys.DirEntryPrefix(inode)), 1, ts)
	if err != nil {
		return errors.Wrap(err, "filesystem scan directory emptiness")
	}
	s.markUnattributableReadForRange(fskeys.DirEntryPrefix(inode), prefixEnd(fskeys.DirEntryPrefix(inode)))
	if len(pairs) > 0 {
		return ErrNotEmpty
	}
	return nil
}

func (s *Service) openRefReadKeys(ctx context.Context, inode uint64, ts uint64) (bool, [][]byte, error) {
	prefix := fskeys.RefPrefix(inode)
	pairs, err := s.store.ScanAt(ctx, prefix, prefixEnd(prefix), 1, ts)
	if err != nil {
		return false, nil, errors.Wrap(err, "filesystem scan open handle refs")
	}
	readKeys := make([][]byte, 0, len(pairs))
	for _, pair := range pairs {
		readKeys = append(readKeys, pair.Key)
	}
	return len(pairs) > 0, readKeys, nil
}

func (s *Service) hasOtherOpenRefs(ctx context.Context, inode uint64, ts uint64, current []byte) (bool, [][]byte, error) {
	prefix := fskeys.RefPrefix(inode)
	pairs, err := s.store.ScanAt(ctx, prefix, prefixEnd(prefix), openRefScanLimit, ts)
	if err != nil {
		return false, nil, errors.Wrap(err, "filesystem scan open handle refs")
	}
	s.markUnattributableReadForRange(prefix, prefixEnd(prefix))
	readKeys := make([][]byte, 0, len(pairs))
	for _, pair := range pairs {
		readKeys = append(readKeys, pair.Key)
		if !bytes.Equal(pair.Key, current) {
			return true, readKeys, nil
		}
	}
	return false, readKeys, nil
}

func (s *Service) allocateInode(ctx context.Context, ts uint64) (uint64, error) {
	for range randomRetryLimit {
		inode, err := s.allocID()
		if err != nil {
			return 0, err
		}
		if inode == 0 || inode == RootInode {
			if s.observer != nil {
				s.observer.ObserveInodeIDCollisionRetry()
			}
			continue
		}
		_, err = s.inodeAt(ctx, inode, ts)
		s.observeReadResult(ctx, fskeys.InodeKey(inode), err)
		if errors.Is(err, ErrNotFound) {
			return inode, nil
		} else if err != nil {
			return 0, err
		}
		if s.observer != nil {
			s.observer.ObserveInodeIDCollisionRetry()
		}
	}
	return 0, ErrInodeCollisionLimit
}

func (s *Service) refPutElem(inode uint64, clientID []byte, fh uint64) (*kv.Elem[kv.OP], error) {
	now := s.now()
	value := OpenHandleLease{
		Inode:       inode,
		ClientID:    append([]byte(nil), clientID...),
		FH:          fh,
		CreatedNsec: now.UnixNano(),
		ExpiresNsec: s.openHandleExpiresNsec(now),
	}
	return putElem(fskeys.RefKey(inode, clientID, fh), value)
}

func (s *Service) refFenceElem(inode uint64) (*kv.Elem[kv.OP], error) {
	return putElem(fskeys.RefFenceKey(inode), unixNsecVersion(s.now().UnixNano()))
}

func (s *Service) openHandleLeaseAt(
	ctx context.Context,
	refKey []byte,
	ts uint64,
) (OpenHandleLease, bool, error) {
	raw, err := s.store.GetAt(ctx, refKey, ts)
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return OpenHandleLease{}, false, nil
		}
		return OpenHandleLease{}, false, errors.Wrap(err, "filesystem read open handle lease")
	}
	lease, err := decodeJSON[OpenHandleLease](raw)
	return lease, err == nil, err
}

func (s *Service) openHandleExpiresNsec(now time.Time) int64 {
	if s.openLeaseTTL == 0 {
		return 0
	}
	return now.Add(s.openLeaseTTL).UnixNano()
}

// readTS returns the leader-fenced snapshot timestamp when available. A
// follower's local applied watermark can run ahead of the leader that serves
// its routed reads. Taking the maximum would let a read at that timestamp
// miss an in-flight write with the same commit timestamp, so OCC could accept
// a stale read-modify-write. Older fences report only Raft indexes and still
// use the local applied watermark.
func (s *Service) readTS(ctx context.Context) (uint64, error) {
	fenceTS, err := s.fenceReadSnapshot(ctx)
	if err != nil {
		return 0, markReadFenceError(err)
	}
	if reader, ok := s.dispatch.(allGroupsLeaseTimestampReader); ok {
		if support, wrapped := reader.(interface{ SupportsAllGroupsLeaseTimestamp() bool }); !wrapped || support.SupportsAllGroupsLeaseTimestamp() {
			return fenceTS, nil
		}
	}
	return max(s.store.LastCommitTS(), fenceTS), nil
}

// fenceReadSnapshot establishes the read freshness bound and returns the
// leader-side commit timestamp when the fence exposes one, else zero.
func (s *Service) fenceReadSnapshot(ctx context.Context) (uint64, error) {
	if reader, ok := s.dispatch.(allGroupsLeaseTimestampReader); ok {
		ts, err := reader.LeaseReadAllGroupsTimestamp(ctx)
		if err != nil {
			return 0, errors.Wrap(err, "filesystem all-groups lease read")
		}
		return ts, nil
	}
	if reader, ok := s.dispatch.(allGroupsLeaseReader); ok {
		if err := reader.LeaseReadAllGroups(ctx); err != nil {
			return 0, errors.Wrap(err, "filesystem all-groups lease read")
		}
		return 0, nil
	}
	if reader, ok := s.dispatch.(leaseReader); ok {
		if _, err := reader.LeaseRead(ctx); err != nil {
			return 0, errors.Wrap(err, "filesystem lease read")
		}
		return 0, nil
	}
	if reader, ok := s.dispatch.(linearizableReader); ok {
		if _, err := reader.LinearizableRead(ctx); err != nil {
			return 0, errors.Wrap(err, "filesystem linearizable read")
		}
	}
	return 0, nil
}

// dispatchTxn binds a Phase-D read voucher to the transaction's caller-supplied
// start timestamp.
//
// The filesystem's snapshot is the applied LastCommitTS watermark, which can
// legitimately sit below the Phase-D floor right after cutover. A cross-shard
// filesystem transaction -- create, rename, truncate, and root initialization
// all span inode, directory, home, usage, or chunk routes -- would then reach
// ShardedCoordinator.validateCallerSuppliedTxnStart with no voucher and be
// rejected with ErrTSOTimestampPrePhaseD.
//
// The voucher is taken here rather than at readTS because every transactional
// path funnels through this one function, so no caller can miss it, and the
// applied-watermark check only becomes more true with time: validating the same
// timestamp later than the read cannot turn a valid snapshot into an invalid
// one. Read-only paths keep using readTS and need no voucher.
func (s *Service) dispatchTxn(
	ctx context.Context,
	startTS uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
) error {
	_, err := s.dispatchTxnWithPolicy(ctx, startTS, elems, readKeys, false)
	return err
}

func (s *Service) dispatchTxnWithPolicy(
	ctx context.Context,
	startTS uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	requireAllParticipants bool,
) (*kv.CoordinateResponse, error) {
	return s.dispatchTxnWithPrimaryPolicy(ctx, startTS, elems, readKeys, requireAllParticipants, nil)
}

func (s *Service) dispatchTxnWithPrimaryPolicy(
	ctx context.Context,
	startTS uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	requireAllParticipants bool,
	primary []byte,
) (*kv.CoordinateResponse, error) {
	return s.dispatchTxnWithPrimaryAtRoute(ctx, startTS, elems, readKeys, requireAllParticipants, primary, 0)
}

func (s *Service) dispatchTxnWithPrimaryAtRoute(
	ctx context.Context,
	startTS uint64,
	elems []*kv.Elem[kv.OP],
	readKeys [][]byte,
	requireAllParticipants bool,
	primary []byte,
	observedRouteVersion uint64,
) (*kv.CoordinateResponse, error) {
	startTS = normalizeEmptyStoreReadTS(startTS)
	reqs := &kv.OperationGroup[kv.OP]{
		Elems:                  elems,
		IsTxn:                  true,
		PrimaryKey:             primary,
		ObservedRouteVersion:   observedRouteVersion,
		RequireAllParticipants: requireAllParticipants,
		StartTS:                startTS,
		ReadKeys:               readKeys,
	}
	coord, ok := s.dispatch.(kv.Coordinator)
	if !ok {
		resp, err := s.dispatch.Dispatch(ctx, reqs)
		return resp, errors.Wrap(err, "filesystem dispatch txn")
	}
	readTimestamp, err := kv.BeginReadTimestampThrough(ctx, coord, startTS,
		"filesystem dispatch txn: begin read timestamp")
	if err != nil {
		return nil, errors.WithStack(err)
	}
	reqs.StartTS = readTimestamp.Timestamp()
	resp, err := kv.DispatchWithReadTimestamp(readTimestamp.WithDispatchVoucher(ctx), coord, reqs)
	return resp, errors.Wrap(err, "filesystem dispatch txn")
}

// emptyStoreReadTS stands in for the zero applied watermark a store that has
// never committed anything reports.
const emptyStoreReadTS = 1

// normalizeEmptyStoreReadTS lifts the empty-store watermark off zero.
//
// LastCommitTS() reports 0 for a store with no committed versions, which is
// exactly the state a cluster is in when the filesystem creates its root inode.
// Phase-D rejects a zero read timestamp outright, so passing it through fails
// root initialization on an otherwise valid empty cluster.
//
// Reading at 1 is the same empty snapshot -- no committed version can be
// visible at either value, because commit timestamps are HLC values whose
// physical half is a Unix millisecond. What it does change is that the start
// timestamp stays caller-supplied: leaving it at zero would instead make the
// coordinator allocate a fresh one at dispatch time, and a root creation that
// committed in between would then carry a commit timestamp *below* that start
// timestamp and slip past the OCC read-set check.
func normalizeEmptyStoreReadTS(ts uint64) uint64 {
	if ts == 0 {
		return emptyStoreReadTS
	}
	return ts
}

func validateName(name []byte) error {
	switch {
	case len(name) == 0:
		return ErrInvalid
	case bytes.Equal(name, []byte(".")), bytes.Equal(name, []byte("..")):
		return ErrInvalid
	case bytes.ContainsAny(name, "/\x00"):
		return ErrInvalid
	default:
		return nil
	}
}

func (m InodeMeta) effectiveChunkSize(fallback uint64) uint64 {
	if m.ChunkSize > 0 {
		return m.ChunkSize
	}
	return fallback
}

func boundedEnd(offset uint64, size uint64, fileSize uint64) uint64 {
	end := saturatingAddUint64(offset, size)
	if end > fileSize {
		end = fileSize
	}
	return end
}

func addUint64(a uint64, b uint64) (uint64, bool) {
	if math.MaxUint64-a < b {
		return 0, true
	}
	return a + b, false
}

func saturatingAddUint64(a uint64, b uint64) uint64 {
	sum, overflow := addUint64(a, b)
	if overflow {
		return math.MaxUint64
	}
	return sum
}

func checkedInt(v uint64) (int, error) {
	if v > uint64(math.MaxInt) {
		return 0, ErrInvalid
	}
	return int(v), nil //nolint:gosec // v is checked against math.MaxInt immediately above.
}

func unixNsecVersion(v int64) uint64 {
	return uint64(v) //nolint:gosec // Unix nanoseconds from time.Now are non-negative for supported runtime dates.
}

func trimChunk(chunk []byte) []byte {
	last := len(chunk)
	for last > 0 && chunk[last-1] == 0 {
		last--
	}
	return append([]byte(nil), chunk[:last]...)
}

type putPair struct {
	key   []byte
	value any
}

func jsonPut(key []byte, value any) putPair {
	return putPair{key: key, value: value}
}

func putElems(pairs ...putPair) ([]*kv.Elem[kv.OP], error) {
	elems := make([]*kv.Elem[kv.OP], 0, len(pairs))
	for _, pair := range pairs {
		elem, err := putElem(pair.key, pair.value)
		if err != nil {
			return nil, err
		}
		elems = append(elems, elem)
	}
	return elems, nil
}

func putElem(key []byte, value any) (*kv.Elem[kv.OP], error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, errors.Wrap(err, "filesystem encode value")
	}
	return &kv.Elem[kv.OP]{Op: kv.Put, Key: append([]byte(nil), key...), Value: raw}, nil
}

func decodeJSON[T any](raw []byte) (T, error) {
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return out, errors.Wrap(err, "filesystem decode value")
	}
	return out, nil
}

func prefixEnd(prefix []byte) []byte {
	out := append([]byte(nil), prefix...)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] != math.MaxUint8 {
			out[i]++
			return out[:i+1]
		}
	}
	return nil
}

func randomNonZeroUint64() (uint64, error) {
	var buf [randomUint64Bytes]byte
	for range randomRetryLimit {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, errors.Wrap(err, "filesystem random id")
		}
		v := binary.BigEndian.Uint64(buf[:])
		if v != 0 {
			return v, nil
		}
	}
	return 0, ErrInodeCollisionLimit
}
