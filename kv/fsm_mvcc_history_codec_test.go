package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"pgregory.net/rapid"
)

func TestMVCCHistoryCommandCanonicalCodec(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var command mvccHistoryCommand
		switch rapid.IntRange(0, 2).Draw(t, "operation") {
		case 0:
			command.Hold = &MVCCHistoryHoldCommand{OldestRequiredTS: rapid.Uint64().Draw(t, "oldest"),
				Hold: store.MVCCHistoryHold{Start: rapid.SliceOfN(rapid.Byte(), 0, 32).Draw(t, "start")}}
		case 1:
			command.Cleanup = &store.MVCCCleanupPlan{Done: rapid.Bool().Draw(t, "done")}
			command.CleanupRequest = rapid.SliceOfN(rapid.Byte(), 1, 32).Draw(t, "request")
		case 2:
			command.Reclaim = &MVCCHistoryReclamationCommand{}
		}
		checkMVCCCanonicalHistoryCommand(t, command)
	})
}

func checkMVCCCanonicalHistoryCommand(t *rapid.T, command mvccHistoryCommand) {
	t.Helper()
	raw, err := marshalMVCCHistory(command)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeMVCCHistoryCommand(raw[1:])
	if err != nil {
		t.Fatalf("could not decode canonical history command: %v", err)
	}
	again, err := marshalMVCCHistory(decoded)
	if err != nil || !bytes.Equal(raw, again) {
		t.Fatalf("history command did not preserve its canonical encoding: %v", err)
	}
	noncanonical := append(bytes.Clone(raw[1:]), ' ')
	if _, err := decodeMVCCHistoryCommand(noncanonical); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected rejection of noncanonical command, got %v", err)
	}
	forged := command
	forged.Hold, forged.Cleanup = &MVCCHistoryHoldCommand{}, &store.MVCCCleanupPlan{}
	withTwo, err := marshalMVCCHistory(forged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeMVCCHistoryCommand(withTwo[1:]); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("expected rejection of composite command, got %v", err)
	}
}
