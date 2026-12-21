package miniredis

import (
	"math/rand/v2"
	"reflect"
	"testing"
)

// randomFrame builds a frame up to `depth` arrays deep.
func randomFrame(r *rand.Rand, depth int) Frame {
	kinds := 6
	if depth == 0 {
		kinds = 5
	}
	switch r.IntN(kinds) {
	case 0:
		return SimpleOf(randomText(r))
	case 1:
		return FaultOf(randomText(r))
	case 2:
		return IntegerOf(r.Int64() - r.Int64())
	case 3:
		b := make([]byte, r.IntN(20))
		for i := range b {
			b[i] = byte(r.IntN(256))
		}
		return BulkOf(b)
	case 4:
		return Frame{Kind: NullBulk}
	}
	items := make([]Frame, r.IntN(4))
	for i := range items {
		items[i] = randomFrame(r, depth-1)
	}
	return Frame{Kind: Array, Items: items}
}

func randomText(r *rand.Rand) string {
	const letters = "abcdefghij KLMNOP0123456789"
	b := make([]byte, r.IntN(12))
	for i := range b {
		b[i] = letters[r.IntN(len(letters))]
	}
	return string(b)
}

func normalize(f Frame) Frame {
	if f.Kind == Bulk && f.Data == nil {
		f.Data = []byte{}
	}
	if f.Kind == Array {
		if f.Items == nil {
			f.Items = []Frame{}
		}
		for i := range f.Items {
			f.Items[i] = normalize(f.Items[i])
		}
	}
	return f
}

func TestEncodeThenParseGivesTheFrameBack(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for range 2000 {
		f := normalize(randomFrame(r, 3))
		wire := Encode(nil, f)
		got, next, ok, err := ParseAt(wire, 0)
		if err != nil || !ok || next != len(wire) {
			t.Fatalf("parse %q: ok=%v next=%d err=%v", wire, ok, next, err)
		}
		if !reflect.DeepEqual(normalize(got), f) {
			t.Fatalf("round trip of %q: got %#v want %#v", wire, got, f)
		}
	}
}

func TestEveryShortPrefixAsksForMore(t *testing.T) {
	wire := Encode(nil, ArrayOf(BulkOf([]byte("set")), BulkOf([]byte("k")), IntegerOf(-12), Frame{Kind: NullBulk}))
	for i := range len(wire) {
		if _, _, ok, err := ParseAt(wire[:i], 0); ok || err != nil {
			t.Fatalf("prefix %q: ok=%v err=%v", wire[:i], ok, err)
		}
	}
}

func TestProtocolErrors(t *testing.T) {
	cases := map[string]string{
		"*x\r\n":       "invalid length 'x'",
		"$-2\r\n":      "invalid length '-2'",
		":1a\r\n":      "invalid integer '1a'",
		"$1\r\nab\r\n": "expected CRLF after bulk data",
		"?\r\n":        "unknown type byte 63",
	}
	for wire, want := range cases {
		_, _, _, err := ParseAt([]byte(wire), 0)
		if err == nil || err.Error() != want {
			t.Errorf("%q: got %v, want %q", wire, err, want)
		}
	}
}

func TestInlineRequests(t *testing.T) {
	buf := []byte("\r\n set  a b\nPING\r\n*1\r\n$4\r\nPING\r\n")
	var got []Frame
	at := 0
	for {
		f, next, ok, err := RequestAt(buf, at)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		got = append(got, f)
		at = next
	}
	want := []Frame{
		ArrayOf(BulkOf([]byte("set")), BulkOf([]byte("a")), BulkOf([]byte("b"))),
		ArrayOf(BulkOf([]byte("PING"))),
		ArrayOf(BulkOf([]byte("PING"))),
	}
	if !reflect.DeepEqual(got, want) || at != len(buf) {
		t.Fatalf("got %#v at %d", got, at)
	}
}

func TestCommandsRoundTrip(t *testing.T) {
	cmds := []Command{
		{Op: Ping},
		{Op: Ping, Value: []byte("hi"), HasValue: true},
		{Op: Get, Keys: [][]byte{[]byte("k")}},
		{Op: Set, Keys: [][]byte{[]byte("k")}, Value: []byte("v")},
		{Op: Set, Keys: [][]byte{[]byte("k")}, Value: []byte("v"), ExpiryMs: 1500},
		{Op: Del, Keys: [][]byte{[]byte("a"), []byte("b")}},
		{Op: Exists, Keys: [][]byte{[]byte("a")}},
		{Op: Ttl, Keys: [][]byte{[]byte("a")}},
		{Op: Pttl, Keys: [][]byte{[]byte("a")}},
		{Op: Publish, Keys: [][]byte{[]byte("ch")}, Value: []byte("m")},
		{Op: Subscribe, Keys: [][]byte{[]byte("ch")}},
		{Op: Unsubscribe, Keys: [][]byte{}},
	}
	for _, c := range cmds {
		got, err := CommandOf(FrameOf(c))
		if err != nil || !reflect.DeepEqual(got, c) {
			t.Errorf("%v: got %#v, %v", c.Op, got, err)
		}
	}
}

func TestCommandErrors(t *testing.T) {
	words := func(ws ...string) Frame {
		var fs []Frame
		for _, w := range ws {
			fs = append(fs, BulkOf([]byte(w)))
		}
		return ArrayOf(fs...)
	}
	cases := []struct {
		f    Frame
		want string
	}{
		{SimpleOf("x"), "ERR Protocol error: expected an array of bulk strings"},
		{ArrayOf(), "ERR empty command"},
		{ArrayOf(IntegerOf(1)), "ERR Protocol error: expected a bulk string"},
		{words("nope"), "ERR unknown command 'nope'"},
		{words("GET"), "ERR wrong number of arguments for 'get' command"},
		{words("del"), "ERR wrong number of arguments for 'del' command"},
		{words("set", "k", "v", "ex"), "ERR syntax error"},
		{words("set", "k", "v", "xx", "1"), "ERR syntax error"},
		{words("set", "k", "v", "ex", "x"), "ERR value is not an integer or out of range"},
		{words("set", "k", "v", "ex", "0"), "ERR invalid expire time in 'set' command"},
		{words("set", "k", "v", "px", "-5"), "ERR invalid expire time in 'set' command"},
	}
	for _, c := range cases {
		_, err := CommandOf(c.f)
		if err == nil || err.Error() != c.want {
			t.Errorf("%#v: got %v, want %q", c.f, err, c.want)
		}
	}
}
