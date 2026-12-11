package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const slotPublicationPrefix = "B/activation-slot/"

func readActivationCommand(ctx context.Context, metadata BootstrapMetadataReader, identity raftbootstrap.Identity, prefix string) (raftbootstrap.ActivationCommand, error) {
	key, err := bootstrapActivationMetadataKey(prefix, identity)
	if err != nil {
		return raftbootstrap.ActivationCommand{}, err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return raftbootstrap.ActivationCommand{}, errors.WithStack(err)
	}
	cmd, matched, err := raftbootstrap.ParseActivationCommand(raw)
	if err != nil || !matched || cmd.Manifest.Identity != identity || (cmd.Proof != nil) != (prefix == slotPublicationPrefix) {
		return raftbootstrap.ActivationCommand{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return cmd, nil
}

func ReadSlotPublication(ctx context.Context, metadata BootstrapMetadataReader, id raftbootstrap.Identity) (raftbootstrap.ActivationCommand, error) {
	cmd, err := readActivationCommand(ctx, metadata, id, slotPublicationPrefix)
	if err != nil {
		return cmd, err
	}
	return cmd, nil
}

func stageActivationEvidence(ctx context.Context, metadata store.RaftControlMetadataStore, id raftbootstrap.EntryIdentity, command raftbootstrap.ActivationCommand, verdict raftbootstrap.ActivationReceiptVerdict) error {
	if command.Proof == nil {
		return nil
	}
	if err := validateSlotPublicationEntry(ctx, metadata, id, command, verdict); err != nil {
		return err
	}
	return storeActivationEvidence(ctx, metadata, slotPublicationPrefix, command)
}

func validateSlotPublicationEntry(ctx context.Context, metadata store.RaftControlMetadataStore, id raftbootstrap.EntryIdentity, command raftbootstrap.ActivationCommand, verdict raftbootstrap.ActivationReceiptVerdict) error {
	if err := command.Proof.Verify(command); err != nil {
		return errors.WithStack(err)
	}
	if verdict != raftbootstrap.ActivationReceiptAlreadyActive {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	r := command.Proof.Receipt
	if id.Index <= r.Entry.Index || id.Term < r.Entry.Term {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	existing, found, err := readActivationReceiptInEntry(ctx, metadata, r.Entry)
	if err != nil || !found || existing != r {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func storeActivationEvidence(ctx context.Context, metadata store.RaftControlMetadataStore, prefix string, command raftbootstrap.ActivationCommand) error {
	raw, err := raftbootstrap.EncodeActivationCommand(command)
	if err != nil {
		return errors.WithStack(err)
	}
	key, err := bootstrapActivationMetadataKey(prefix, command.Manifest.Identity)
	if err != nil {
		return err
	}
	old, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err == nil {
		return compareActivationEvidence(ctx, metadata, command, old, raw)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, key, raw))
}

func compareActivationEvidence(ctx context.Context, metadata BootstrapMetadataReader, command raftbootstrap.ActivationCommand, old, raw []byte) error {
	if bytes.Equal(old, raw) {
		return nil
	}
	if command.Proof != nil {
		prev, err := ReadSlotPublication(ctx, metadata, command.Manifest.Identity)
		if err == nil && prev.Proof.Receipt == command.Proof.Receipt {
			return nil
		}
	}
	return errors.WithStack(raftbootstrap.ErrInconsistent)
}

// ReadActivationManifest retrieves the complete v1 manifest persisted by the
// original activation transaction. Its digest still requires an independent pin.
func ReadActivationManifest(ctx context.Context, metadata BootstrapMetadataReader, id raftbootstrap.Identity) (raftbootstrap.BaselineManifest, error) {
	key, err := bootstrapActivationMetadataKey("B/activation/", id)
	if err != nil {
		return raftbootstrap.BaselineManifest{}, err
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return raftbootstrap.BaselineManifest{}, errors.WithStack(err)
	}
	m, err := raftbootstrap.ParseBaselineManifest(raw)
	return m, errors.WithStack(err)
}
