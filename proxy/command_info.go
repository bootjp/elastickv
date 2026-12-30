package proxy

const (
	commandInfoFlagsIndex       = 2
	commandInfoCategoriesIndex  = 6
	commandInfoTipsIndex        = 7
	commandInfoKeySpecsIndex    = 8
	commandInfoSubcommandsIndex = 9
	keyAndFlagsPairWidth        = 2
)

// beginCommandArray writes the array header or the complete scalar fallback.
// Callers that need to validate the whole array must do so before emitting it.
func beginCommandArray(w respWriter, value any) ([]any, bool) {
	values, ok := value.([]any)
	if !ok {
		writeRedisValue(w, value)
		return nil, false
	}
	w.WriteArray(len(values))
	return values, true
}

// COMMAND INFO uses RESP2 simple strings for command flags, ACL categories,
// tips and key-spec flags. go-redis decodes both string types as Go strings,
// so the parsed proxy restores these fields from the documented reply shape.
func writeCommandInfoResponse(w respWriter, resp any, err error) {
	if err != nil {
		writeResponse(w, nil, err)
		return
	}
	writeCommandEntries(w, resp, writeCommandInfoEntry)
}

func writeCommandEntries(w respWriter, value any, writeEntry func(respWriter, any)) {
	entries, ok := beginCommandArray(w, value)
	if !ok {
		return
	}
	for _, entry := range entries {
		writeEntry(w, entry)
	}
}

func writeCommandInfoEntry(w respWriter, value any) {
	entry, ok := beginCommandArray(w, value)
	if !ok {
		return
	}
	for i, field := range entry {
		switch i {
		case commandInfoFlagsIndex, commandInfoCategoriesIndex, commandInfoTipsIndex:
			writeStatusStringArray(w, field)
		case commandInfoKeySpecsIndex:
			// Each key specification uses the same nested flag pairs as COMMAND DOCS.
			writeCommandEntries(w, field, writeCommandDocsValue)
		case commandInfoSubcommandsIndex:
			writeCommandEntries(w, field, writeCommandInfoEntry)
		default:
			writeRedisValue(w, field)
		}
	}
}

func writeCommandGetKeysAndFlagsResponse(w respWriter, resp any, err error) {
	if err != nil {
		writeResponse(w, nil, err)
		return
	}
	writeCommandEntries(w, resp, writeKeyAndFlags)
}

func writeKeyAndFlags(w respWriter, entry any) {
	pair, ok := entry.([]any)
	if !ok || len(pair) != keyAndFlagsPairWidth {
		writeRedisValue(w, entry)
		return
	}
	w.WriteArray(keyAndFlagsPairWidth)
	writeRedisValue(w, pair[0])
	writeStatusStringArray(w, pair[1])
}

func writeStatusStringArray(w respWriter, value any) {
	items, ok := commandStatusStrings(value)
	if !ok {
		writeRedisValue(w, value)
		return
	}
	writeCommandStatuses(w, items)
}
