// Package memcomparable encodes byte strings in their original sort order.
package memcomparable

const (
	escape     = 0x00
	terminator = 0x01
	escapedNUL = 0xff
)

// AppendPrefix escapes embedded zero bytes without terminating the segment.
func AppendPrefix(dst, src []byte) []byte {
	for _, b := range src {
		if b == escape {
			dst = append(dst, escape, escapedNUL)
		} else {
			dst = append(dst, b)
		}
	}
	return dst
}

// AppendSegment encodes a complete byte string. No complete encoding is a
// prefix of another complete encoding.
func AppendSegment(dst, src []byte) []byte {
	return append(AppendPrefix(dst, src), escape, terminator)
}

// ConsumeSegment appends the decoded segment to dst and returns the unread
// suffix. ok is false for an incomplete or noncanonical segment.
func ConsumeSegment(dst, src []byte) (decoded, suffix []byte, ok bool) {
	for i := 0; i < len(src); i++ {
		if b := src[i]; b != escape {
			dst = append(dst, b)
			continue
		}
		i++
		if i == len(src) {
			break
		}
		switch src[i] {
		case terminator:
			return dst, src[i+1:], true
		case escapedNUL:
			dst = append(dst, escape)
		default:
			return nil, nil, false
		}
	}
	return nil, nil, false
}
