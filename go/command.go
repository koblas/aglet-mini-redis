package miniredis

import (
	"strconv"
	"strings"
)

// Op names a command.
type Op int

const (
	Ping Op = iota
	Get
	Set
	Del
	Exists
	Ttl
	Pttl
	Publish
	Subscribe
	Unsubscribe
)

var opNames = [...]string{"ping", "get", "set", "del", "exists", "ttl", "pttl", "publish", "subscribe", "unsubscribe"}

func (o Op) String() string { return opNames[o] }

// Command is one parsed request. Keys holds the keys or channels; Value
// holds SET's value, PUBLISH's message or PING's message (with HasValue).
// ExpiryMs is SET's EX or PX in milliseconds, 0 for none.
type Command struct {
	Op       Op
	Keys     [][]byte
	Value    []byte
	HasValue bool
	ExpiryMs int64
}

// The bounds Redis would accept, matching the AGL version's TtlSeconds and
// TtlMillis refinements.
const (
	maxTTLSeconds = 1_000_000_000_000
	maxTTLMillis  = 1_000_000_000_000_000
)

// CommandError is the client's error reply for a frame that is not a
// command.
type CommandError string

func (e CommandError) Error() string { return string(e) }

func wrongArity(name string) error {
	return CommandError("ERR wrong number of arguments for '" + name + "' command")
}

const (
	errNotAnArray = CommandError("ERR Protocol error: expected an array of bulk strings")
	errEmpty      = CommandError("ERR empty command")
	errNotBulk    = CommandError("ERR Protocol error: expected a bulk string")
	errSyntax     = CommandError("ERR syntax error")
	errBadExpiry  = CommandError("ERR invalid expire time in 'set' command")
	errNotInteger = CommandError("ERR value is not an integer or out of range")
)

// CommandOf gives the command a client's frame asks for.
func CommandOf(f Frame) (Command, error) {
	if f.Kind != Array {
		return Command{}, errNotAnArray
	}
	words := make([][]byte, 0, len(f.Items))
	for _, item := range f.Items {
		if item.Kind != Bulk {
			return Command{}, errNotBulk
		}
		words = append(words, item.Data)
	}
	if len(words) == 0 {
		return Command{}, errEmpty
	}
	name := strings.ToLower(string(words[0]))
	args := words[1:]
	switch name {
	case "ping":
		switch len(args) {
		case 0:
			return Command{Op: Ping}, nil
		case 1:
			return Command{Op: Ping, Value: args[0], HasValue: true}, nil
		}
		return Command{}, wrongArity(name)
	case "get", "ttl", "pttl":
		if len(args) != 1 {
			return Command{}, wrongArity(name)
		}
		op := map[string]Op{"get": Get, "ttl": Ttl, "pttl": Pttl}[name]
		return Command{Op: op, Keys: args}, nil
	case "set":
		return set(args)
	case "del", "exists", "subscribe":
		if len(args) == 0 {
			return Command{}, wrongArity(name)
		}
		op := map[string]Op{"del": Del, "exists": Exists, "subscribe": Subscribe}[name]
		return Command{Op: op, Keys: args}, nil
	case "publish":
		if len(args) != 2 {
			return Command{}, wrongArity(name)
		}
		return Command{Op: Publish, Keys: args[:1], Value: args[1]}, nil
	case "unsubscribe":
		return Command{Op: Unsubscribe, Keys: args}, nil
	}
	return Command{}, CommandError("ERR unknown command '" + name + "'")
}

// set parses SET key value [EX seconds | PX milliseconds].
func set(args [][]byte) (Command, error) {
	if len(args) < 2 {
		return Command{}, wrongArity("set")
	}
	c := Command{Op: Set, Keys: args[:1], Value: args[1]}
	switch len(args) {
	case 2:
		return c, nil
	case 4:
	default:
		return Command{}, errSyntax
	}
	n, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil {
		return Command{}, errNotInteger
	}
	switch strings.ToLower(string(args[2])) {
	case "ex":
		if n < 1 || n > maxTTLSeconds {
			return Command{}, errBadExpiry
		}
		c.ExpiryMs = n * 1000
	case "px":
		if n < 1 || n > maxTTLMillis {
			return Command{}, errBadExpiry
		}
		c.ExpiryMs = n
	default:
		return Command{}, errSyntax
	}
	return c, nil
}

// FrameOf is the frame a client sends for c: the inverse of CommandOf.
func FrameOf(c Command) Frame {
	words := []Frame{BulkOf([]byte(c.Op.String()))}
	switch c.Op {
	case Ping:
		if c.HasValue {
			words = append(words, BulkOf(c.Value))
		}
	case Set:
		words = append(words, BulkOf(c.Keys[0]), BulkOf(c.Value))
		if c.ExpiryMs > 0 {
			words = append(words, BulkOf([]byte("px")), BulkOf(strconv.AppendInt(nil, c.ExpiryMs, 10)))
		}
	case Publish:
		words = append(words, BulkOf(c.Keys[0]), BulkOf(c.Value))
	default:
		for _, k := range c.Keys {
			words = append(words, BulkOf(k))
		}
	}
	return ArrayOf(words...)
}
