package proxy

// go-redis decodes RESP simple strings and bulk strings into the same Go
// string type. In COMMAND DOCS that distinction matters to clients:
// redis-cli requires argument flags to be simple strings.
// Reconstruct those fields from the reply schema when forwarding DOCS.
func writeCommandDocsResponse(w respWriter, resp any, err error) {
	if err != nil {
		writeResponse(w, nil, err)
		return
	}
	writeCommandDocsValue(w, resp)
}

func writeCommandDocsValue(w respWriter, value any) {
	switch v := value.(type) {
	case []any:
		writeCommandDocsArray(w, v)
	case string:
		// All other strings in COMMAND DOCS are bulk strings, including
		// text that happens to match a common status such as "OK".
		w.WriteBulkString(v)
	default:
		writeRedisValue(w, v)
	}
}

func writeCommandDocsArray(w respWriter, values []any) {
	w.WriteArray(len(values))
	for i := 0; i < len(values); i++ {
		// RESP2 maps are alternating key/value arrays. Redis emits both
		// argument flags and command doc_flags with addReplyStatus.
		if i%2 == 0 && i+1 < len(values) && writeCommandDocsFlagPair(w, values[i], values[i+1]) {
			i++
			continue
		}
		writeCommandDocsValue(w, values[i])
	}
}

func writeCommandDocsFlagPair(w respWriter, keyValue, value any) bool {
	key, ok := keyValue.(string)
	if !ok || (key != "flags" && key != "doc_flags") {
		return false
	}
	flags, ok := commandStatusStrings(value)
	if !ok {
		return false
	}
	w.WriteBulkString(key)
	writeCommandStatuses(w, flags)
	return true
}

// Check the complete array before writing a key or header. A mixed array
// must fall back to ordinary RESP encoding as a unit.
func commandStatusStrings(value any) ([]string, bool) {
	flags, ok := value.([]any)
	if !ok {
		return nil, false
	}
	items := make([]string, len(flags))
	for i, flag := range flags {
		item, ok := flag.(string)
		if !ok {
			return nil, false
		}
		items[i] = item
	}
	return items, true
}

func writeCommandStatuses(w respWriter, items []string) {
	w.WriteArray(len(items))
	for _, item := range items {
		w.WriteString(item)
	}
}
