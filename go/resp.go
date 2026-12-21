package miniredis

import (
	"bytes"
	"fmt"
	"strconv"
)

// Kind tells which RESP2 value a Frame holds.
type Kind int

const (
	Simple Kind = iota
	Fault
	Integer
	Bulk
	NullBulk
	Array
	NullArray
)

// Frame is one RESP2 value. Text holds Simple and Fault, Int holds
// Integer, Data holds Bulk, and Items holds Array.
type Frame struct {
	Kind  Kind
	Text  string
	Int   int64
	Data  []byte
	Items []Frame
}

func SimpleOf(s string) Frame  { return Frame{Kind: Simple, Text: s} }
func FaultOf(s string) Frame   { return Frame{Kind: Fault, Text: s} }
func IntegerOf(n int64) Frame  { return Frame{Kind: Integer, Int: n} }
func BulkOf(b []byte) Frame    { return Frame{Kind: Bulk, Data: b} }
func ArrayOf(f ...Frame) Frame { return Frame{Kind: Array, Items: f} }

// ProtocolError says why a buffer is not RESP.
type ProtocolError struct{ msg string }

func (e *ProtocolError) Error() string { return e.msg }

func protoErr(format string, args ...any) error {
	return &ProtocolError{fmt.Sprintf(format, args...)}
}

var crlf = []byte("\r\n")

// readLine gives the line from `from` to its CR LF and where the next item
// starts, or ok=false when the buffer holds no CR LF yet.
func readLine(buf []byte, from int) (line string, next int, ok bool) {
	i := bytes.Index(buf[from:], crlf)
	if i < 0 {
		return "", 0, false
	}
	return string(buf[from : from+i]), from + i + 2, true
}

// ParseAt parses one frame starting at `from`. ok=false means the buffer
// ends before the frame does; read more and try again.
func ParseAt(buf []byte, from int) (f Frame, next int, ok bool, err error) {
	if from >= len(buf) {
		return Frame{}, 0, false, nil
	}
	kind := buf[from]
	line, next, ok := readLine(buf, from+1)
	if !ok {
		return Frame{}, 0, false, nil
	}
	switch kind {
	case '+':
		return SimpleOf(line), next, true, nil
	case '-':
		return FaultOf(line), next, true, nil
	case ':':
		n, err := strconv.ParseInt(line, 10, 64)
		if err != nil {
			return Frame{}, 0, false, protoErr("invalid integer '%s'", line)
		}
		return IntegerOf(n), next, true, nil
	case '$':
		return parseBulk(buf, line, next)
	case '*':
		return parseArray(buf, line, next)
	}
	return Frame{}, 0, false, protoErr("unknown type byte %d", kind)
}

func parseBulk(buf []byte, line string, next int) (Frame, int, bool, error) {
	size, err := strconv.ParseInt(line, 10, 64)
	if err != nil {
		return Frame{}, 0, false, protoErr("invalid length '%s'", line)
	}
	if size == -1 {
		return Frame{Kind: NullBulk}, next, true, nil
	}
	if size < 0 {
		return Frame{}, 0, false, protoErr("invalid length '%s'", line)
	}
	end := next + int(size)
	if end+2 > len(buf) {
		return Frame{}, 0, false, nil
	}
	if buf[end] != '\r' || buf[end+1] != '\n' {
		return Frame{}, 0, false, protoErr("expected CRLF after bulk data")
	}
	data := make([]byte, size)
	copy(data, buf[next:end])
	return BulkOf(data), end + 2, true, nil
}

func parseArray(buf []byte, line string, next int) (Frame, int, bool, error) {
	size, err := strconv.ParseInt(line, 10, 64)
	if err != nil {
		return Frame{}, 0, false, protoErr("invalid length '%s'", line)
	}
	if size == -1 {
		return Frame{Kind: NullArray}, next, true, nil
	}
	if size < 0 {
		return Frame{}, 0, false, protoErr("invalid length '%s'", line)
	}
	items := make([]Frame, 0, min(size, 64))
	at := next
	for range size {
		item, after, ok, err := ParseAt(buf, at)
		if err != nil || !ok {
			return Frame{}, 0, false, err
		}
		items = append(items, item)
		at = after
	}
	return Frame{Kind: Array, Items: items}, at, true, nil
}

// RequestAt parses one client request at `from`: a RESP array, or an
// inline command (`PING\r\n`), which redis-benchmark sends. An inline
// command is one line of words split on spaces; blank lines are skipped,
// as Redis does.
func RequestAt(buf []byte, from int) (Frame, int, bool, error) {
	at := from
	for at < len(buf) {
		if buf[at] == '*' {
			return ParseAt(buf, at)
		}
		i := bytes.IndexByte(buf[at:], '\n')
		if i < 0 {
			return Frame{}, 0, false, nil
		}
		end := at + i
		line := bytes.TrimSuffix(buf[at:end], []byte("\r"))
		var words []Frame
		for w := range bytes.SplitSeq(line, []byte(" ")) {
			if len(w) > 0 {
				words = append(words, BulkOf(bytes.Clone(w)))
			}
		}
		if len(words) > 0 {
			return ArrayOf(words...), end + 1, true, nil
		}
		at = end + 1
	}
	return Frame{}, 0, false, nil
}

// Encode appends the wire form of f to dst.
func Encode(dst []byte, f Frame) []byte {
	switch f.Kind {
	case Simple:
		dst = append(append(append(dst, '+'), f.Text...), crlf...)
	case Fault:
		dst = append(append(append(dst, '-'), f.Text...), crlf...)
	case Integer:
		dst = append(strconv.AppendInt(append(dst, ':'), f.Int, 10), crlf...)
	case Bulk:
		dst = append(strconv.AppendInt(append(dst, '$'), int64(len(f.Data)), 10), crlf...)
		dst = append(append(dst, f.Data...), crlf...)
	case NullBulk:
		dst = append(dst, "$-1\r\n"...)
	case Array:
		dst = append(strconv.AppendInt(append(dst, '*'), int64(len(f.Items)), 10), crlf...)
		for _, item := range f.Items {
			dst = Encode(dst, item)
		}
	case NullArray:
		dst = append(dst, "*-1\r\n"...)
	}
	return dst
}
