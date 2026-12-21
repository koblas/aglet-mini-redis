package miniredis

import (
	"container/heap"
	"container/list"
)

type entry struct {
	value    []byte
	deadline int64 // ms on the server's clock; 0 for none
	use      *list.Element
}

type due struct {
	at  int64
	key string
}

// deadlines is a min-heap of (deadline, key). An item may be stale (the key
// was overwritten or deleted); Purge checks each against the keyspace.
type deadlines []due

func (d deadlines) Len() int           { return len(d) }
func (d deadlines) Less(i, j int) bool { return d[i].at < d[j].at }
func (d deadlines) Swap(i, j int)      { d[i], d[j] = d[j], d[i] }
func (d *deadlines) Push(x any)        { *d = append(*d, x.(due)) }
func (d *deadlines) Pop() any {
	old := *d
	x := old[len(old)-1]
	*d = old[:len(old)-1]
	return x
}

// DB is the keyspace. It is not safe for concurrent use; the server holds
// it behind a mutex. With a limit above 0 it holds at most that many keys,
// and a new key past it evicts the least recently used.
type DB struct {
	data     map[string]*entry
	expiries deadlines
	recency  *list.List // front: most recently used key
	limit    int
}

func NewDB(limit int) *DB {
	return &DB{data: map[string]*entry{}, recency: list.New(), limit: limit}
}

func (db *DB) Len() int { return len(db.data) }

func (db *DB) forget(key string) bool {
	e, ok := db.data[key]
	if !ok {
		return false
	}
	db.recency.Remove(e.use)
	delete(db.data, key)
	return true
}

func (db *DB) live(key string, now int64) *entry {
	e, ok := db.data[key]
	if !ok || (e.deadline != 0 && e.deadline <= now) {
		return nil
	}
	return e
}

func (db *DB) put(key string, value []byte, deadline int64) {
	db.forget(key)
	for db.limit > 0 && len(db.data) >= db.limit {
		oldest := db.recency.Back()
		db.forget(oldest.Value.(string))
	}
	db.data[key] = &entry{value: value, deadline: deadline, use: db.recency.PushFront(key)}
	if deadline != 0 {
		heap.Push(&db.expiries, due{deadline, key})
	}
}

// Apply runs one keyspace command at time `now` (ms) and gives the reply.
func (db *DB) Apply(c Command, now int64) Frame {
	switch c.Op {
	case Ping:
		if c.HasValue {
			return BulkOf(c.Value)
		}
		return SimpleOf("PONG")
	case Get:
		e := db.live(string(c.Keys[0]), now)
		if e == nil {
			return Frame{Kind: NullBulk}
		}
		db.recency.MoveToFront(e.use)
		return BulkOf(e.value)
	case Set:
		var deadline int64
		if c.ExpiryMs > 0 {
			deadline = now + c.ExpiryMs
		}
		db.put(string(c.Keys[0]), c.Value, deadline)
		return SimpleOf("OK")
	case Del:
		var n int64
		for _, k := range c.Keys {
			present := db.live(string(k), now) != nil
			if db.forget(string(k)) && present {
				n++
			}
		}
		return IntegerOf(n)
	case Exists:
		var n int64
		for _, k := range c.Keys {
			if db.live(string(k), now) != nil {
				n++
			}
		}
		return IntegerOf(n)
	case Ttl:
		return IntegerOf(db.remaining(string(c.Keys[0]), now, 1000))
	case Pttl:
		return IntegerOf(db.remaining(string(c.Keys[0]), now, 1))
	}
	return FaultOf("ERR internal: " + c.Op.String() + " reached the keyspace")
}

// remaining is TTL's answer: -2 for no key, -1 for no expiry, else the time
// left in `unit` ms, rounded to nearest as Redis does.
func (db *DB) remaining(key string, now, unit int64) int64 {
	e := db.live(key, now)
	switch {
	case e == nil:
		return -2
	case e.deadline == 0:
		return -1
	}
	return (e.deadline - now + unit/2) / unit
}

// Purge removes every key whose deadline is `now` or earlier and gives how
// many it removed.
func (db *DB) Purge(now int64) int {
	removed := 0
	for len(db.expiries) > 0 && db.expiries[0].at <= now {
		d := heap.Pop(&db.expiries).(due)
		if e, ok := db.data[d.key]; ok && e.deadline == d.at {
			db.forget(d.key)
			removed++
		}
	}
	return removed
}

// NextDeadline is the earliest deadline, if any key is set to expire.
func (db *DB) NextDeadline() (int64, bool) {
	if len(db.expiries) == 0 {
		return 0, false
	}
	return db.expiries[0].at, true
}
