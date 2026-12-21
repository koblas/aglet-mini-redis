package miniredis

import (
	"reflect"
	"testing"
)

func key(s string) [][]byte { return [][]byte{[]byte(s)} }

func setCmd(k, v string, expiryMs int64) Command {
	return Command{Op: Set, Keys: key(k), Value: []byte(v), ExpiryMs: expiryMs}
}

func expect(t *testing.T, got, want Frame) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

var null = Frame{Kind: NullBulk}

func TestGetSetDelExists(t *testing.T) {
	db := NewDB(0)
	expect(t, db.Apply(Command{Op: Get, Keys: key("a")}, 0), null)
	expect(t, db.Apply(setCmd("a", "1", 0), 0), SimpleOf("OK"))
	expect(t, db.Apply(Command{Op: Get, Keys: key("a")}, 0), BulkOf([]byte("1")))
	both := [][]byte{[]byte("a"), []byte("b"), []byte("a")}
	expect(t, db.Apply(Command{Op: Exists, Keys: both}, 0), IntegerOf(2))
	expect(t, db.Apply(Command{Op: Del, Keys: both[:2]}, 0), IntegerOf(1))
	expect(t, db.Apply(Command{Op: Exists, Keys: key("a")}, 0), IntegerOf(0))
}

// Time is a parameter of Apply, so expiry is tested with no clock.
func TestExpiryAndTTL(t *testing.T) {
	db := NewDB(0)
	db.Apply(setCmd("k", "v", 1500), 1000)
	expect(t, db.Apply(Command{Op: Ttl, Keys: key("k")}, 1000), IntegerOf(2))
	expect(t, db.Apply(Command{Op: Pttl, Keys: key("k")}, 1000), IntegerOf(1500))
	expect(t, db.Apply(Command{Op: Get, Keys: key("k")}, 2499), BulkOf([]byte("v")))
	expect(t, db.Apply(Command{Op: Get, Keys: key("k")}, 2500), null)
	expect(t, db.Apply(Command{Op: Ttl, Keys: key("k")}, 2500), IntegerOf(-2))
	db.Apply(setCmd("n", "v", 0), 0)
	expect(t, db.Apply(Command{Op: Ttl, Keys: key("n")}, 0), IntegerOf(-1))
	expect(t, db.Apply(Command{Op: Del, Keys: key("k")}, 2500), IntegerOf(0))
}

func TestPurgeRemovesOnlyDueKeys(t *testing.T) {
	db := NewDB(0)
	db.Apply(setCmd("a", "v", 100), 0)
	db.Apply(setCmd("b", "v", 200), 0)
	db.Apply(setCmd("a", "v", 0), 50) // overwritten: its old deadline is stale
	if n := db.Purge(150); n != 0 {
		t.Fatalf("purged %d at 150", n)
	}
	if n := db.Purge(200); n != 1 || db.Len() != 1 {
		t.Fatalf("purged %d at 200, %d left", n, db.Len())
	}
	if _, ok := db.NextDeadline(); ok {
		t.Fatal("a deadline is left")
	}
}

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	db := NewDB(2)
	db.Apply(setCmd("a", "1", 0), 0)
	db.Apply(setCmd("b", "2", 0), 0)
	db.Apply(Command{Op: Get, Keys: key("a")}, 0) // b is now oldest
	db.Apply(setCmd("c", "3", 0), 0)
	expect(t, db.Apply(Command{Op: Get, Keys: key("b")}, 0), null)
	expect(t, db.Apply(Command{Op: Get, Keys: key("a")}, 0), BulkOf([]byte("1")))
	expect(t, db.Apply(Command{Op: Get, Keys: key("c")}, 0), BulkOf([]byte("3")))
	db.Apply(setCmd("c", "4", 0), 0) // an overwrite evicts nothing
	if db.Len() != 2 {
		t.Fatalf("%d keys", db.Len())
	}
}
