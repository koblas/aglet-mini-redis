package miniredis

import (
	"bufio"
	"errors"
	"io"
	"log"
	"net"
	"sync"
	"time"
)

// slowSubscriber is how long a publish waits on one subscriber's full
// outbox before it skips the message, as the AGL version does.
const slowSubscriber = time.Second

// Server serves one keyspace and one set of pub/sub channels.
type Server struct {
	mu    sync.Mutex
	db    *DB
	start time.Time
	wake  chan struct{}

	subMu sync.Mutex
	subs  map[string]map[*session]struct{}
}

func NewServer(maxKeys int) *Server {
	return &Server{
		db:    NewDB(maxKeys),
		start: time.Now(),
		wake:  make(chan struct{}, 1),
		subs:  map[string]map[*session]struct{}{},
	}
}

func (s *Server) now() int64 { return time.Since(s.start).Milliseconds() }

// Serve accepts connections until the listener closes, each in a goroutine
// of its own, beside one goroutine that expires keys.
func (s *Server) Serve(l net.Listener) error {
	done := make(chan struct{})
	defer close(done)
	go s.expire(done)
	for {
		conn, err := l.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		go s.session(conn)
	}
}

// expire removes keys as their deadlines pass. It sleeps until the earliest
// deadline, or until a SET with an expiry wakes it to look again.
func (s *Server) expire(done <-chan struct{}) {
	timer := time.NewTimer(time.Hour)
	for {
		s.mu.Lock()
		now := s.now()
		s.db.Purge(now)
		next, ok := s.db.NextDeadline()
		s.mu.Unlock()
		wait := time.Hour
		if ok {
			wait = time.Duration(next-now) * time.Millisecond
		}
		timer.Reset(wait)
		select {
		case <-done:
			return
		case <-s.wake:
		case <-timer.C:
		}
	}
}

// session is one client connection. Replies and pushed messages share one
// outbox, so a message counted before an UNSUBSCRIBE reaches the client
// before its confirmation, as Redis orders them.
type session struct {
	out      chan []byte
	channels map[string]struct{}
}

func (s *Server) session(conn net.Conn) {
	me := &session{out: make(chan []byte, 64), channels: map[string]struct{}{}}
	written := make(chan struct{})
	go func() {
		defer close(written)
		w := bufio.NewWriter(conn)
		for b := range me.out {
			if _, err := w.Write(b); err != nil {
				break
			}
			if len(me.out) == 0 && w.Flush() != nil {
				break
			}
		}
		for range me.out {
		}
	}()
	err := s.converse(conn, me)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
		log.Printf("connection ended: %v", err)
	}
	s.leave(me)
	close(me.out)
	<-written
	conn.Close()
}

func (s *Server) converse(conn net.Conn, me *session) error {
	buf := make([]byte, 0, 4096)
	chunk := make([]byte, 4096)
	for {
		n, err := conn.Read(chunk)
		if err != nil {
			return err
		}
		buf = append(buf, chunk[:n]...)
		at := 0
		var reply []byte
		for {
			f, next, ok, err := RequestAt(buf, at)
			if err != nil {
				me.out <- Encode(reply, FaultOf("ERR Protocol error: "+err.Error()))
				return nil
			}
			if !ok {
				break
			}
			for _, answer := range s.respond(me, f) {
				reply = Encode(reply, answer)
			}
			at = next
		}
		if len(reply) > 0 {
			me.out <- reply
		}
		buf = append(buf[:0], buf[at:]...)
	}
}

func (s *Server) respond(me *session, f Frame) []Frame {
	c, err := CommandOf(f)
	if err != nil {
		return []Frame{FaultOf(err.Error())}
	}
	subscribed := len(me.channels) > 0
	if subscribed && c.Op != Ping && c.Op != Subscribe && c.Op != Unsubscribe {
		return []Frame{FaultOf("ERR Can't execute '" + c.Op.String() +
			"': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context")}
	}
	switch c.Op {
	case Subscribe:
		return s.subscribe(me, c.Keys)
	case Unsubscribe:
		return s.unsubscribe(me, c.Keys)
	case Publish:
		return []Frame{IntegerOf(s.publish(string(c.Keys[0]), c.Value))}
	case Ping:
		if subscribed {
			return []Frame{ArrayOf(BulkOf([]byte("pong")), BulkOf(c.Value))}
		}
	}
	s.mu.Lock()
	answer := s.db.Apply(c, s.now())
	s.mu.Unlock()
	if c.Op == Set && c.ExpiryMs > 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
	return []Frame{answer}
}

func confirm(kind string, channel []byte, count int) Frame {
	named := Frame{Kind: NullBulk}
	if channel != nil {
		named = BulkOf(channel)
	}
	return ArrayOf(BulkOf([]byte(kind)), named, IntegerOf(int64(count)))
}

func (s *Server) subscribe(me *session, channels [][]byte) []Frame {
	out := make([]Frame, 0, len(channels))
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for _, ch := range channels {
		name := string(ch)
		if _, ok := me.channels[name]; !ok {
			if s.subs[name] == nil {
				s.subs[name] = map[*session]struct{}{}
			}
			s.subs[name][me] = struct{}{}
			me.channels[name] = struct{}{}
		}
		out = append(out, confirm("subscribe", ch, len(me.channels)))
	}
	return out
}

func (s *Server) unsubscribe(me *session, channels [][]byte) []Frame {
	if len(channels) == 0 {
		for name := range me.channels {
			channels = append(channels, []byte(name))
		}
	}
	if len(channels) == 0 {
		return []Frame{confirm("unsubscribe", nil, 0)}
	}
	out := make([]Frame, 0, len(channels))
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for _, ch := range channels {
		name := string(ch)
		if _, ok := me.channels[name]; ok {
			s.part(me, name)
		}
		out = append(out, confirm("unsubscribe", ch, len(me.channels)))
	}
	return out
}

// part drops me from one channel. The caller holds subMu.
func (s *Server) part(me *session, name string) {
	delete(me.channels, name)
	delete(s.subs[name], me)
	if len(s.subs[name]) == 0 {
		delete(s.subs, name)
	}
}

func (s *Server) leave(me *session) {
	s.subMu.Lock()
	defer s.subMu.Unlock()
	for name := range me.channels {
		s.part(me, name)
	}
}

// publish delivers a message to each subscriber of `channel` and gives how
// many it reached.
func (s *Server) publish(channel string, message []byte) int64 {
	frame := Encode(nil, ArrayOf(BulkOf([]byte("message")), BulkOf([]byte(channel)), BulkOf(message)))
	s.subMu.Lock()
	defer s.subMu.Unlock()
	var n int64
	for sub := range s.subs[channel] {
		select {
		case sub.out <- frame:
			n++
		case <-time.After(slowSubscriber):
		}
	}
	return n
}
