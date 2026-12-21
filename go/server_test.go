package miniredis

import (
	"bufio"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"
)

func startServer(t *testing.T, maxKeys int) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go NewServer(maxKeys).Serve(l)
	return l.Addr().String()
}

type client struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	buf  []byte
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &client{t: t, conn: conn, r: bufio.NewReader(conn)}
}

// read gives the next reply frame.
func (c *client) read() Frame {
	c.t.Helper()
	c.conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	for {
		f, next, ok, err := ParseAt(c.buf, 0)
		if err != nil {
			c.t.Fatal(err)
		}
		if ok {
			c.buf = c.buf[next:]
			return f
		}
		chunk := make([]byte, 4096)
		n, err := c.r.Read(chunk)
		if err != nil {
			c.t.Fatal(err)
		}
		c.buf = append(c.buf, chunk[:n]...)
	}
}

func (c *client) send(words ...string) {
	c.t.Helper()
	var fs []Frame
	for _, w := range words {
		fs = append(fs, BulkOf([]byte(w)))
	}
	if _, err := c.conn.Write(Encode(nil, ArrayOf(fs...))); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) do(words ...string) Frame {
	c.t.Helper()
	c.send(words...)
	return c.read()
}

func TestCommandSplitAtEveryByte(t *testing.T) {
	c := dial(t, startServer(t, 0))
	wire := Encode(nil, ArrayOf(BulkOf([]byte("set")), BulkOf([]byte("k")), BulkOf([]byte("v"))))
	for i := range wire {
		c.conn.Write(wire[i : i+1])
	}
	expect(t, c.read(), SimpleOf("OK"))
	expect(t, c.do("get", "k"), BulkOf([]byte("v")))
}

func TestPipelinedAndInline(t *testing.T) {
	c := dial(t, startServer(t, 0))
	c.conn.Write([]byte("PING\r\nset a 1\r\n*2\r\n$3\r\nget\r\n$1\r\na\r\n"))
	expect(t, c.read(), SimpleOf("PONG"))
	expect(t, c.read(), SimpleOf("OK"))
	expect(t, c.read(), BulkOf([]byte("1")))
}

func TestProtocolErrorClosesTheConnection(t *testing.T) {
	c := dial(t, startServer(t, 0))
	c.conn.Write([]byte("*x\r\n"))
	expect(t, c.read(), FaultOf("ERR Protocol error: invalid length 'x'"))
	if _, err := c.r.ReadByte(); err == nil {
		t.Fatal("connection still open")
	}
}

func TestManyClientsShareKeys(t *testing.T) {
	addr := startServer(t, 0)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			c := dial(t, addr)
			k := string(rune('a' + i))
			if got := c.do("set", k, k); !reflect.DeepEqual(got, SimpleOf("OK")) {
				t.Errorf("set %s: %#v", k, got)
			}
		})
	}
	wg.Wait()
	c := dial(t, addr)
	expect(t, c.do("exists", "a", "b", "c", "d", "e", "f", "g", "h"), IntegerOf(8))
}

// The only test that waits on the real clock: the reaper runs on it.
func TestReaperRemovesExpiredKeys(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	defer l.Close()
	s := NewServer(0)
	go s.Serve(l)
	c := dial(t, l.Addr().String())
	expect(t, c.do("set", "k", "v", "px", "30"), SimpleOf("OK"))
	time.Sleep(100 * time.Millisecond)
	s.mu.Lock()
	n := s.db.Len()
	s.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d keys still in memory", n)
	}
}

func TestPublishAndSubscribe(t *testing.T) {
	addr := startServer(t, 0)
	sub, pub := dial(t, addr), dial(t, addr)
	expect(t, sub.do("subscribe", "news", "sport"), ArrayOf(BulkOf([]byte("subscribe")), BulkOf([]byte("news")), IntegerOf(1)))
	expect(t, sub.read(), ArrayOf(BulkOf([]byte("subscribe")), BulkOf([]byte("sport")), IntegerOf(2)))
	expect(t, sub.do("get", "k"), FaultOf("ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"))
	expect(t, sub.do("ping"), ArrayOf(BulkOf([]byte("pong")), BulkOf([]byte{})))
	expect(t, pub.do("publish", "news", "hi"), IntegerOf(1))
	expect(t, pub.do("publish", "weather", "hi"), IntegerOf(0))
	expect(t, sub.read(), ArrayOf(BulkOf([]byte("message")), BulkOf([]byte("news")), BulkOf([]byte("hi"))))
	sub.send("unsubscribe")
	got := []Frame{sub.read(), sub.read()}
	counts := []int64{got[0].Items[2].Int, got[1].Items[2].Int}
	if !reflect.DeepEqual(counts, []int64{1, 0}) {
		t.Fatalf("unsubscribe counts %v", counts)
	}
	expect(t, pub.do("publish", "news", "hi"), IntegerOf(0))
	expect(t, sub.do("get", "k"), null)
}
