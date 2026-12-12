package migrationwire

import (
	pb "github.com/bootjp/elastickv/proto"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

const (
	cursorKeyField    protowire.Number = 141
	cursorTSField     protowire.Number = 142
	eventKeyField     protowire.Number = 151
	eventTSField      protowire.Number = 152
	eventKindField    protowire.Number = 153
	eventPayloadField protowire.Number = 154
	eventExpiryField  protowire.Number = 155
	eventsItemField   protowire.Number = 161
	pageHeaderField   protowire.Number = 171
	pageSequenceField protowire.Number = 172
	pagePriorField    protowire.Number = 173
	pageNextField     protowire.Number = 174
	pageTerminalField protowire.Number = 175
	pageDigestField   protowire.Number = 176
	pageEventsField   protowire.Number = 177
)

func bytesSize(field protowire.Number, value []byte) int {
	if len(value) == 0 {
		return 0
	}
	return protowire.SizeTag(field) + protowire.SizeBytes(len(value))
}

func varintSize(field protowire.Number, value uint64) int {
	if value == 0 {
		return 0
	}
	return protowire.SizeTag(field) + protowire.SizeVarint(value)
}

func messageSize(field protowire.Number, size int) int {
	return protowire.SizeTag(field) + protowire.SizeBytes(size)
}

func cursorSize(cursor *v4.Cursor) int {
	if cursor == nil {
		return 0
	}
	return bytesSize(cursorKeyField, cursor.RawKey) + varintSize(cursorTSField, cursor.OriginalTS)
}

func eventSize(event *v4.Event) int {
	if event == nil {
		return 0
	}
	size := bytesSize(eventKeyField, event.RawKey) + varintSize(eventTSField, event.OriginalTS)
	switch event.Kind {
	case 0:
	case v4.Value, v4.Delete, v4.Absent:
		size += protowire.SizeTag(eventKindField) + 1
	default:
		size += proto.Size(&pb.MigrationV4Event{Kind: pb.MigrationV4EventKind(event.Kind)})
	}
	if event.Payload != nil {
		size += messageSize(eventPayloadField, len(event.Payload))
	}
	return size + varintSize(eventExpiryField, event.ExpireAt)
}

func (Codec) EventSize(event *v4.Event) int {
	return messageSize(eventsItemField, eventSize(event))
}

func (c Codec) PageSize(page *v4.Page) int {
	if page == nil {
		return 0
	}
	size := bytesSize(pageHeaderField, page.HeaderDigest) + varintSize(pageSequenceField, page.Sequence)
	if page.PriorCursor != nil {
		size += messageSize(pagePriorField, cursorSize(page.PriorCursor))
	}
	if page.NextCursor != nil {
		size += messageSize(pageNextField, cursorSize(page.NextCursor))
	}
	if page.Terminal {
		size += varintSize(pageTerminalField, 1)
	}
	size += bytesSize(pageDigestField, page.EventDigest)
	if page.OrderedEvents != nil {
		eventsSize := 0
		for _, event := range page.OrderedEvents.Events {
			eventsSize += c.EventSize(event)
		}
		size += messageSize(pageEventsField, eventsSize)
	}
	return size
}
