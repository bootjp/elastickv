package clusterbootstrap

import (
	"bytes"
	"encoding/binary"

	"github.com/bootjp/elastickv/internal/encryption/fsmwire"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var ErrBootstrapAdmissionPayload = errors.New("bootstrap proposal payload is malformed, unsupported, or outside its admission lane")

const (
	BootstrapPayloadSingle           byte = 0x00
	BootstrapPayloadBatch            byte = 0x01
	BootstrapPayloadHLC              byte = 0x02
	BootstrapPayloadImport           byte = 0x09
	BootstrapPayloadPromote          byte = 0x0b
	bootstrapPayloadRetire           byte = 0x0c
	BootstrapPayloadCleanup          byte = 0x0d
	BootstrapPayloadBackup           byte = 0x0e
	BootstrapPayloadReadiness        byte = 0x0f
	bootstrapPayloadReplicatedBackup byte = 0x16
	bootstrapPayloadScalarSize            = 8
	bootstrapPayloadMaximumSize           = 64 * 1024 * 1024
)

// ValidateBootstrapAdmissionPayload checks the COMPLETE final native bytes,
// outside A. A tag selects a decoder, never permission by itself. There is no
// legacy bare-protobuf fallback or unverified encrypted-envelope exception.
// This structural lane check does not replace applied policy/receipt checks.
func ValidateBootstrapAdmissionPayload(kind raftadmission.Kind, payload []byte) error {
	if len(payload) == 0 || len(payload) > bootstrapPayloadMaximumSize {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	validate := bootstrapAdmissionPayloadValidator(kind)
	if validate == nil {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	if err := validate(payload); err != nil {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

var bootstrapAdmissionPayloadValidators = map[raftadmission.Kind]func([]byte) error{
	raftadmission.Data:              validateBootstrapDataPayload,
	raftadmission.Maintenance:       validateMaintenancePayload,
	raftadmission.HLC:               validateBootstrapHLCPayload,
	raftadmission.Allocator:         validateBootstrapAllocatorPayload,
	raftadmission.Catalog:           validateBootstrapCatalogPayload,
	raftadmission.Registration:      validateBootstrapRegistrationPayload,
	raftadmission.Control:           validateBootstrapControlPayload,
	raftadmission.LearnerCompletion: validateBootstrapLearnerCompletionPayload,
	raftadmission.MVCCActivation:    validateBootstrapMVCCActivationPayload,
	raftadmission.Recovery:          validateBootstrapActivationPayload,
	raftadmission.Rotation:          ValidateBootstrapRotationPayload,
}

func bootstrapAdmissionPayloadValidator(kind raftadmission.Kind) func([]byte) error {
	return bootstrapAdmissionPayloadValidators[kind]
}

func validateBootstrapActivationPayload(payload []byte) error {
	_, matched, err := raftbootstrap.ParseActivationCommand(payload)
	if err != nil || !matched {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

func validateBootstrapControlPayload(payload []byte) error {
	if !bootstrapPreparePayload(payload) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return nil
}

func bootstrapMVCCActivationIdentity(payload []byte) (raftbootstrap.Identity, bool, error) {
	if raftengine.IsMigrationDrainPublicationFrame(payload) {
		publication, err := kv.DecodeMigrationDrainPublication(payload)
		id := raftbootstrap.Identity{Cluster: publication.Inventory.Lineage, Group: publication.Inventory.Group}
		return id, true, errors.WithStack(err)
	}
	if bytes.HasPrefix(payload, []byte(raftengine.RouteScopedMigrationFrame)) {
		cmd, err := kv.DecodeRouteScopedMigrationActivation(payload)
		return raftbootstrap.Identity{Cluster: cmd.Lineage, Group: cmd.Group}, true, errors.WithStack(err)
	}
	cmd, matched, err := kv.DecodeMVCCActivationCommand(payload)
	return raftbootstrap.Identity{Cluster: cmd.Lineage, Group: cmd.Group}, matched, errors.WithStack(err)
}

func validateBootstrapMVCCActivationPayload(payload []byte) error {
	_, matched, err := bootstrapMVCCActivationIdentity(payload)
	if err != nil || !matched {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

func validateBootstrapLearnerCompletionPayload(payload []byte) error {
	_, matched, err := kv.DecodeMVCCLearnerCompletion(payload)
	if err != nil || !matched {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

func validateBootstrapHLCPayload(payload []byte) error {
	if len(payload) != 1+bootstrapPayloadScalarSize || payload[0] != BootstrapPayloadHLC {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	// HLC has 48 physical bits. Both KV/TSO accept the same positive ceiling;
	// values outside the timestamp domain must not become bootstrap progress.
	ceiling := binary.BigEndian.Uint64(payload[1:])
	if ceiling == 0 || ceiling >= uint64(1)<<48 {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return nil
}

func validateBootstrapAllocatorPayload(payload []byte) error {
	// These versioned envelopes are private in kv/tso_fsm.go and tso_pending.go.
	// Compare the complete frame after decoding its scalar, never just its tag.
	if bytes.Equal(payload, []byte("\x07TSOC\x01")) {
		return nil
	}
	const headerSize = len("\x07TSOF\x01")
	if len(payload) != headerSize+bootstrapPayloadScalarSize {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	floor := binary.BigEndian.Uint64(payload[headerSize:])
	if floor == 0 || floor == ^uint64(0) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	for _, header := range []string{"\x07TSOF\x01", "\x07TSOD\x01", "\x07TSOP\x01"} {
		canonical := binary.BigEndian.AppendUint64([]byte(header), floor)
		if bytes.Equal(payload, canonical) {
			return nil
		}
	}
	return errors.WithStack(ErrBootstrapAdmissionPayload)
}

func validateBootstrapRegistrationPayload(payload []byte) error {
	if payload[0] != fsmwire.OpRegistration {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	registration, err := fsmwire.DecodeRegistration(payload[1:])
	if err != nil {
		return errors.Wrap(err, "decode bootstrap writer registration")
	}
	if registration.DEKID == 0 || registration.FullNodeID == 0 {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return nil
}

func validateBootstrapCatalogPayload(payload []byte) error {
	command, matched, err := kv.ParseGuardedBootstrapCommand(payload)
	if err != nil || !matched {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	switch command.Kind {
	case raftbootstrap.ControlGuardedWatermark:
		return nil // The existing guarded parser fully validates the inner scalar.
	case raftbootstrap.ControlGuardedCatalog:
		if kv.IsMigrationV4CatalogCommand(command.Inner) {
			return nil // ParseGuardedBootstrapCommand verified the typed canonical intent.
		}
		// The guarded parser validates the catalog shape and witness. Also
		// reject unknown nested protobuf fields/enums in the decoded request.
		var request pb.Request
		if err := decodeBootstrapAdmissionProto(command.Inner[1:], &request); err != nil {
			return err
		}
		return validateBootstrapKVRequest(&request)
	case raftbootstrap.ControlActivate, raftbootstrap.ControlReserve, raftbootstrap.ControlAbort:
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return errors.WithStack(ErrBootstrapAdmissionPayload)
}

func validateBootstrapDataPayload(payload []byte) error {
	if bytes.Equal(payload, kv.EncodeCommitTSFenceActivation()) || bytes.Equal(payload, kv.EncodePrefixCommitTSFenceActivation()) {
		return nil
	}
	if _, matched, err := kv.DecodeWatermarkAdvance(payload); matched {
		return errors.Wrap(err, "decode data read watermark")
	}
	if bytes.Equal(payload, kv.EncodeMigrationVersionIdentityActivation()) {
		return nil
	}
	if raftengine.IsTxnOwnerFrame(payload) {
		_, err := kv.DecodeTxnOwnerRaftPayload(payload)
		return errors.WithStack(err)
	}
	if raftengine.IsDynamoItemFrame(payload) {
		_, err := kv.DecodeDynamoItemRaftPayload(payload)
		return errors.WithStack(err)
	}
	if raftengine.IsVersionCASRaftPayload(payload) {
		return validateBootstrapVersionCASPayload(payload)
	}
	return validateBootstrapTaggedPayload(payload)
}

func validateBootstrapTaggedPayload(payload []byte) error {
	switch payload[0] {
	case BootstrapPayloadSingle:
		return validateBootstrapKVSingle(payload[1:])
	case BootstrapPayloadBatch:
		return validateBootstrapKVBatch(payload[1:])
	case BootstrapPayloadBackup:
		return validateBootstrapBackupPayload(payload)
	case bootstrapPayloadReplicatedBackup:
		return validateBootstrapReplicatedBackupPayload(payload)
	default:
		return validateBootstrapMigrationPayload(payload)
	}
}

func validateBootstrapKVSingle(body []byte) error {
	var request pb.Request
	if err := decodeBootstrapAdmissionProto(body, &request); err != nil {
		return err
	}
	if kv.HasCASMutation([]*pb.Request{&request}) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return validateBootstrapKVRequest(&request)
}

func validateBootstrapGenerationOnePhasePayload(payload []byte) error {
	request, err := kv.DecodeGenerationOnePhaseRaftPayload(payload)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := decodeBootstrapAdmissionProto(payload[len(raftengine.GenerationOnePhaseFrame):], request); err != nil {
		return err
	}
	return validateBootstrapKVRequest(request)
}

func validateBootstrapVersionCASPayload(payload []byte) error {
	request, err := kv.DecodeVersionCASRaftPayload(payload)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := decodeBootstrapAdmissionProto(payload[len(raftengine.VersionCASFrame):], request); err != nil {
		return err
	}
	return validateBootstrapKVRequest(request)
}

func validateBootstrapKVBatch(payload []byte) error {
	var command pb.RaftCommand
	if err := decodeBootstrapAdmissionProto(payload, &command); err != nil {
		return err
	}
	if len(command.Requests) == 0 || kv.HasCASMutation(command.Requests) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	for _, request := range command.Requests {
		if err := validateBootstrapKVRequest(request); err != nil {
			return err
		}
	}
	return nil
}

func validateBootstrapKVRequest(request *pb.Request) error {
	if kv.HasTxnOwnerMeta(request) || kv.HasDynamoItemMeta(request) || request == nil || request.Ts == 0 || request.Ts == ^uint64(0) || len(request.Mutations) == 0 ||
		(!request.IsTxn && request.Phase != pb.Phase_NONE) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return nil
}

func validateBootstrapBackupPayload(payload []byte) error {
	// This existing decoder checks every legacy backup/prepare subtype and its
	// complete length. Only after that parse do we distinguish the two lanes.
	if err := kv.ValidateForwardedAdminPayload(payload); err != nil {
		return errors.Wrap(err, "decode data backup control")
	}
	if bootstrapPreparePayload(payload) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return nil
}

func validateBootstrapReplicatedBackupPayload(payload []byte) error {
	var command kv.ReplicatedBackupCommand
	const headerSize = 2 // opcode and version
	if len(payload) != headerSize+binary.Size(command) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	if _, err := binary.Decode(payload[headerSize:], binary.BigEndian, &command); err != nil {
		return errors.Wrap(err, "decode replicated backup control")
	}
	canonical, err := kv.EncodeReplicatedBackupCommand(command)
	if err != nil || !bytes.Equal(payload, canonical) {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

func validateBootstrapMigrationPayload(payload []byte) error {
	if raftengine.IsGenerationOnePhaseFrame(payload) {
		return validateBootstrapGenerationOnePhasePayload(payload)
	}
	if _, matched, err := kv.MigrationHistoryPayloadScope(payload); matched {
		return errors.WithStack(err)
	}
	var message proto.Message
	switch payload[0] {
	case BootstrapPayloadImport:
		message = &pb.ImportRangeVersionsRequest{}
	case BootstrapPayloadPromote:
		message = &pb.PromoteStagedVersionsRequest{}
	case BootstrapPayloadCleanup:
		message = &pb.CleanupMigrationRequest{}
	case BootstrapPayloadReadiness:
		message = &pb.TargetStagedReadinessRequest{}
	case bootstrapPayloadRetire:
		return validateBootstrapRetirePayload(payload)
	default:
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	if len(payload) == 1 {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	return decodeBootstrapAdmissionProto(payload[1:], message)
}

func validateBootstrapRetirePayload(payload []byte) error {
	if len(payload) == 1+bootstrapPayloadScalarSize && binary.BigEndian.Uint64(payload[1:]) != 0 {
		return nil
	}
	return errors.WithStack(ErrBootstrapAdmissionPayload)
}

func decodeBootstrapAdmissionProto(payload []byte, message proto.Message) error {
	// Discarding unknowns and comparing the FULL deterministic re-encoding
	// rejects unknown fields at every nesting level, duplicates, concatenated
	// commands, overlong varints and trailing bytes instead of silently accepting
	// protobuf's usual last-value-wins/unknown-field semantics.
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(payload, message); err != nil {
		return errors.Wrap(err, "decode bootstrap proposal protobuf")
	}
	canonical, err := (proto.MarshalOptions{Deterministic: true}).Marshal(message)
	if err != nil || !bytes.Equal(payload, canonical) || !bootstrapAdmissionKnownFields(message.ProtoReflect()) {
		return errors.Join(ErrBootstrapAdmissionPayload, err)
	}
	return nil
}

func bootstrapAdmissionKnownFields(message protoreflect.Message) bool {
	valid := true
	message.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		valid = bootstrapAdmissionKnownField(field, value)
		return valid
	})
	return valid
}

func bootstrapAdmissionKnownField(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
	if field.IsMap() {
		return false // None of the supported native command schemas has maps.
	}
	if field.IsList() {
		list := value.List()
		for i := 0; i < list.Len(); i++ {
			if !bootstrapAdmissionKnownValue(field, list.Get(i)) {
				return false
			}
		}
		return true
	}
	return bootstrapAdmissionKnownValue(field, value)
}

func bootstrapAdmissionKnownValue(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
	if field.Enum() != nil {
		return field.Enum().Values().ByNumber(value.Enum()) != nil
	}
	if field.Message() != nil {
		return bootstrapAdmissionKnownFields(value.Message())
	}
	return true
}

func validateMaintenancePayload(payload []byte) error {
	if _, matched, err := kv.V4ParticipantPayloadScope(payload); matched {
		return errors.WithStack(err)
	}
	if _, ok := raftengine.TxnOwnerActivationGroup(payload); ok {
		return nil
	}
	if raftengine.IsTxnOwnerProtocol(payload) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	if _, ok := raftengine.DynamoReceiptActivationGroup(payload); ok {
		return nil
	}
	if raftengine.IsDynamoReceiptFrame(payload) {
		return errors.WithStack(ErrBootstrapAdmissionPayload)
	}
	if kv.IsTxnAttemptActivation(payload) {
		return nil
	}
	return validateBootstrapDataPayload(payload)
}
