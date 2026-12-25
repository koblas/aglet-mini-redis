//! The server: one thread and one kqueue loop, as Redis works, so the
//! keyspace needs no lock. All connections read into one buffer and build
//! their replies in another. A connection holds memory of its own only
//! for a request that came in part, or for replies its client is slow to
//! take, so an idle one costs under 2 KB.

const std = @import("std");
const builtin = @import("builtin");
const resp = @import("resp.zig");
const Db = @import("store.zig").Db;
const c = std.c;
const Allocator = std.mem.Allocator;
const Buffer = std.ArrayList(u8);

/// The most read from one connection before the others get their turn.
const read_size = 64 * 1024;

/// Replies are sent once this much is waiting, and at the end of each read.
const reply_size = 256 * 1024;

/// A subscriber with more than this unsent misses further messages.
const slow_subscriber = 8 * 1024 * 1024;

/// The bounds Redis would accept, as in the AGL version.
const max_ttl_seconds = 1_000_000_000_000;
const max_ttl_millis = 1_000_000_000_000_000;

const Op = enum { ping, get, set, del, exists, ttl, pttl, publish, subscribe, unsubscribe };
const ops = std.StaticStringMap(Op).initComptime(blk: {
    const names = std.meta.fieldNames(Op);
    var pairs: [names.len]struct { []const u8, Op } = undefined;
    for (names, &pairs) |name, *pair| pair.* = .{ name, @field(Op, name) };
    break :blk pairs;
});

const Conn = struct {
    fd: c.fd_t,
    /// Bytes read but not answered: a request that has not all come, or
    /// what follows a reply still to be sent.
    in: Buffer = .empty,
    /// Replies the socket would not take yet.
    out: Buffer = .empty,
    /// The socket is full: nothing more is read or answered until `out` is
    /// sent.
    blocked: bool = false,
    /// To be closed once `out` is sent.
    ending: bool = false,
    /// To be closed when this round of events is done.
    done: bool = false,
    /// Subscriptions; each name belongs to `Server.channels`.
    channels: std.StringArrayHashMapUnmanaged(void) = .empty,
};

const Subscribers = std.AutoArrayHashMapUnmanaged(*Conn, void);

pub const Server = struct {
    gpa: Allocator,
    db: Db,
    kq: c_int,
    listener: c.fd_t,
    port: u16,
    /// The time, read once for each round of events, as Redis does.
    now: i64,
    input: []u8,
    reply: Buffer = .empty,
    /// A message on its way to subscribers.
    message: Buffer = .empty,
    parser: resp.Parser = .{},
    conns: std.AutoArrayHashMapUnmanaged(*Conn, void) = .empty,
    channels: std.StringHashMapUnmanaged(Subscribers) = .empty,
    finished: std.ArrayList(*Conn) = .empty,
    stopping: std.atomic.Value(bool) = .init(false),

    pub fn init(gpa: Allocator, port: u16, max_keys: usize) !Server {
        // A client that goes while it is written to gives an error instead.
        ignore(.PIPE);
        const listener = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
        if (listener < 0) return failed("socket");
        errdefer _ = c.close(listener);
        const on: c_int = 1;
        _ = c.setsockopt(listener, c.SOL.SOCKET, c.SO.REUSEADDR, &on, @sizeOf(c_int));
        var addr: c.sockaddr.in = .{
            .port = std.mem.nativeToBig(u16, port),
            .addr = std.mem.nativeToBig(u32, 0x7F000001),
        };
        var len: c.socklen_t = @sizeOf(c.sockaddr.in);
        if (c.bind(listener, @ptrCast(&addr), len) != 0) return failed("bind");
        if (c.listen(listener, 1024) != 0) return failed("listen");
        if (c.getsockname(listener, @ptrCast(&addr), &len) != 0) return failed("getsockname");
        try setNonblocking(listener);
        const kq = c.kqueue();
        if (kq < 0) return failed("kqueue");
        errdefer _ = c.close(kq);
        const input = try gpa.alloc(u8, read_size);
        errdefer gpa.free(input);
        const server: Server = .{
            .gpa = gpa,
            .db = .{ .gpa = gpa, .limit = max_keys },
            .kq = kq,
            .listener = listener,
            .port = std.mem.bigToNative(u16, addr.port),
            .now = millis(),
            .input = input,
        };
        if (!server.watch(listener, c.EVFILT.READ, c.EV.ADD, null)) return failed("kevent");
        return server;
    }

    /// Has `run` return on SIGINT or SIGTERM.
    pub fn stopOnSignals(s: *const Server) !void {
        for ([_]c.SIG{ .INT, .TERM }) |sig| {
            ignore(sig); // kqueue still reports it.
            if (!s.watch(@intCast(@backingInt(sig)), c.EVFILT.SIGNAL, c.EV.ADD, null)) return failed("kevent");
        }
    }

    pub fn deinit(s: *Server) void {
        for (s.conns.keys()) |conn| s.free(conn);
        s.conns.deinit(s.gpa);
        var lists = s.channels.iterator();
        while (lists.next()) |channel| {
            s.gpa.free(channel.key_ptr.*);
            channel.value_ptr.deinit(s.gpa);
        }
        s.channels.deinit(s.gpa);
        s.finished.deinit(s.gpa);
        s.parser.deinit(s.gpa);
        s.message.deinit(s.gpa);
        s.reply.deinit(s.gpa);
        s.gpa.free(s.input);
        s.db.deinit();
        _ = c.close(s.kq);
        _ = c.close(s.listener);
    }

    /// Serves until a signal, or until `stopping` is set and one more event
    /// comes.
    pub fn run(s: *Server) !void {
        var events: [512]c.Kevent = undefined;
        while (!s.stopping.load(.acquire)) {
            var timeout: c.timespec = undefined;
            const until: ?*const c.timespec = if (s.db.nextDeadline()) |at| blk: {
                const left = @max(at - s.now, 0);
                // Capped: kevent rejects waits of many years.
                timeout = .{ .sec = @min(@divTrunc(left, 1000), 86400), .nsec = @rem(left, 1000) * 1_000_000 };
                break :blk &timeout;
            } else null;
            const n = c.kevent(s.kq, &events, 0, &events, events.len, until);
            if (n < 0 and c.errno(n) != .INTR) return failed("kevent");
            s.now = millis();
            s.db.purge(s.now);
            for (events[0..@intCast(@max(n, 0))]) |event| {
                if (event.filter == c.EVFILT.SIGNAL) return;
                if (event.udata == 0) {
                    try s.accept();
                    continue;
                }
                const conn: *Conn = @ptrFromInt(event.udata);
                if (conn.done) continue;
                if (event.filter == c.EVFILT.WRITE) try s.drain(conn) else try s.receive(conn);
            }
            for (s.finished.items) |conn| s.close(conn);
            s.finished.clearRetainingCapacity();
        }
    }

    fn accept(s: *Server) !void {
        while (true) {
            // Any error waits for the next event: none is waiting, the
            // client is gone, or there are too many open files.
            const fd = c.accept(s.listener, null, null);
            if (fd < 0) return;
            const on: c_int = 1;
            _ = c.setsockopt(fd, c.IPPROTO.TCP, c.TCP.NODELAY, &on, @sizeOf(c_int));
            const conn = try s.gpa.create(Conn);
            conn.* = .{ .fd = fd };
            try s.conns.put(s.gpa, conn, {});
            setNonblocking(fd) catch {
                try s.finish(conn);
                continue;
            };
            if (!s.watch(fd, c.EVFILT.READ, c.EV.ADD, conn)) try s.finish(conn);
        }
    }

    /// Has `conn` closed at the end of the round, when no event names it.
    fn finish(s: *Server, conn: *Conn) !void {
        if (conn.done) return;
        conn.done = true;
        try s.finished.append(s.gpa, conn);
    }

    fn close(s: *Server, conn: *Conn) void {
        for (conn.channels.keys()) |name| s.leave(conn, name);
        _ = s.conns.swapRemove(conn);
        s.free(conn);
    }

    fn free(s: *Server, conn: *Conn) void {
        _ = c.close(conn.fd);
        conn.in.deinit(s.gpa);
        conn.out.deinit(s.gpa);
        conn.channels.deinit(s.gpa);
        s.gpa.destroy(conn);
    }

    fn watch(s: *const Server, fd: c.fd_t, filter: i16, flags: u16, conn: ?*Conn) bool {
        const change = [1]c.Kevent{.{
            .ident = @intCast(fd),
            .filter = filter,
            .flags = flags,
            .fflags = 0,
            .data = 0,
            .udata = @intFromPtr(conn),
        }};
        var none: [1]c.Kevent = undefined;
        return c.kevent(s.kq, &change, 1, &none, 0, null) == 0;
    }

    /// Reads once and answers every whole request.
    fn receive(s: *Server, conn: *Conn) !void {
        if (conn.blocked) return;
        // With nothing left over from last time, the shared buffer will do.
        const whole = conn.in.items.len == 0;
        if (!whole) try conn.in.ensureUnusedCapacity(s.gpa, read_size);
        const room = if (whole) s.input else conn.in.unusedCapacitySlice();
        const n = c.read(conn.fd, room.ptr, room.len);
        if (n < 0) switch (c.errno(n)) {
            .AGAIN, .INTR => return,
            else => return s.finish(conn),
        };
        if (n == 0) return s.finish(conn);
        const got: usize = @intCast(n);
        if (whole) {
            const used = try s.answer(conn, room[0..got]);
            if (used < got) try conn.in.appendSlice(s.gpa, room[used..got]);
        } else {
            conn.in.items.len += got;
            try s.answerPending(conn);
        }
    }

    fn answerPending(s: *Server, conn: *Conn) !void {
        const used = try s.answer(conn, conn.in.items);
        const left = conn.in.items.len - used;
        if (left == 0) return conn.in.clearAndFree(s.gpa);
        std.mem.copyForwards(u8, conn.in.items[0..left], conn.in.items[used..]);
        conn.in.items.len = left;
    }

    /// Answers the whole requests in `buf` and gives how many bytes they
    /// took. It stops early when the client stops taking replies.
    fn answer(s: *Server, conn: *Conn, buf: []const u8) !usize {
        s.reply.clearRetainingCapacity();
        var at: usize = 0;
        while (!conn.blocked and !conn.done) {
            const next = s.parser.request(s.gpa, buf, at) catch |e| switch (e) {
                error.Protocol => {
                    try s.fault("ERR Protocol error: {s}", .{s.parser.message.items});
                    conn.ending = true;
                    at = buf.len;
                    break;
                },
                else => return e,
            } orelse break;
            try s.command(conn, s.parser.words.items);
            at = next;
            if (s.reply.items.len >= reply_size) {
                try s.send(conn, s.reply.items);
                s.reply.clearRetainingCapacity();
            }
        }
        try s.send(conn, s.reply.items);
        if (s.reply.capacity > 4 * reply_size) s.reply.clearAndFree(s.gpa);
        if (conn.ending and !conn.blocked) try s.finish(conn);
        return at;
    }

    /// Writes what the socket takes now, and keeps the rest for `drain`.
    fn send(s: *Server, conn: *Conn, data: []const u8) !void {
        if (conn.done) return;
        var at: usize = 0;
        while (!conn.blocked and at < data.len) {
            const n = c.write(conn.fd, data[at..].ptr, data.len - at);
            if (n >= 0) {
                at += @intCast(n);
            } else switch (c.errno(n)) {
                .INTR => {},
                .AGAIN => {
                    conn.blocked = true;
                    if (!s.watch(conn.fd, c.EVFILT.WRITE, c.EV.ADD, conn) or
                        !s.watch(conn.fd, c.EVFILT.READ, c.EV.DISABLE, conn)) return s.finish(conn);
                },
                else => return s.finish(conn),
            }
        }
        if (at < data.len) try conn.out.appendSlice(s.gpa, data[at..]);
    }

    /// The socket has room again: sends what is waiting, then goes on with
    /// the requests that waited behind it.
    fn drain(s: *Server, conn: *Conn) !void {
        const n = c.write(conn.fd, conn.out.items.ptr, conn.out.items.len);
        if (n < 0) switch (c.errno(n)) {
            .AGAIN, .INTR => return,
            else => return s.finish(conn),
        };
        const sent: usize = @intCast(n);
        const left = conn.out.items.len - sent;
        std.mem.copyForwards(u8, conn.out.items[0..left], conn.out.items[sent..]);
        conn.out.items.len = left;
        if (left > 0) return;
        conn.out.clearAndFree(s.gpa);
        conn.blocked = false;
        if (conn.ending) return s.finish(conn);
        if (!s.watch(conn.fd, c.EVFILT.WRITE, c.EV.DELETE, conn) or
            !s.watch(conn.fd, c.EVFILT.READ, c.EV.ENABLE, conn)) return s.finish(conn);
        if (conn.in.items.len > 0) try s.answerPending(conn);
    }

    fn fault(s: *Server, comptime text: []const u8, args: anytype) !void {
        try s.reply.print(s.gpa, "-" ++ text ++ "\r\n", args);
    }

    fn arity(s: *Server, op: Op) !void {
        try s.fault("ERR wrong number of arguments for '{s}' command", .{@tagName(op)});
    }

    /// Runs one request and adds its reply.
    fn command(s: *Server, conn: *Conn, words: []const []const u8) !void {
        const gpa = s.gpa;
        const out = &s.reply;
        if (s.parser.not_array) return s.fault("ERR Protocol error: expected an array of bulk strings", .{});
        if (s.parser.not_bulk) return s.fault("ERR Protocol error: expected a bulk string", .{});
        if (words.len == 0) return s.fault("ERR empty command", .{});
        var lower: [16]u8 = undefined;
        const known = if (words[0].len <= lower.len) ops.get(std.ascii.lowerString(&lower, words[0])) else null;
        const op = known orelse {
            const name = try std.ascii.allocLowerString(gpa, words[0]);
            defer gpa.free(name);
            return s.fault("ERR unknown command '{s}'", .{name});
        };
        const args = words[1..];
        // The word counts are checked first, as a command that is not one
        // gets that error whether or not the connection may run it.
        const fits = switch (op) {
            .ping => args.len <= 1,
            .get, .ttl, .pttl => args.len == 1,
            .set => args.len >= 2,
            .del, .exists, .subscribe => args.len >= 1,
            .publish => args.len == 2,
            .unsubscribe => true,
        };
        if (!fits) return s.arity(op);
        const deadline: ?i64 = if (op == .set) s.expiry(args[2..]) catch |e| return switch (e) {
            error.Syntax => s.fault("ERR syntax error", .{}),
            error.NotInteger => s.fault("ERR value is not an integer or out of range", .{}),
            error.BadExpiry => s.fault("ERR invalid expire time in 'set' command", .{}),
        } else null;
        const subscribed = conn.channels.count() > 0;
        if (subscribed) switch (op) {
            .ping, .subscribe, .unsubscribe => {},
            else => return s.fault("ERR Can't execute '{s}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context", .{@tagName(op)}),
        };
        switch (op) {
            .ping => if (subscribed) {
                try out.appendSlice(gpa, "*2\r\n$4\r\npong\r\n");
                try resp.bulk(out, gpa, if (args.len > 0) args[0] else "");
            } else if (args.len > 0) {
                try resp.bulk(out, gpa, args[0]);
            } else try out.appendSlice(gpa, "+PONG\r\n"),
            .get => if (s.db.get(args[0], s.now)) |value| {
                try resp.bulk(out, gpa, value);
            } else try out.appendSlice(gpa, "$-1\r\n"),
            .set => {
                try s.db.put(args[0], args[1], deadline);
                try out.appendSlice(gpa, "+OK\r\n");
            },
            .del, .exists => {
                var n: i64 = 0;
                for (args) |key| {
                    const present = if (op == .del) s.db.del(key, s.now) else s.db.exists(key, s.now);
                    n += @intFromBool(present);
                }
                try resp.integer(out, gpa, n);
            },
            .ttl => try resp.integer(out, gpa, s.db.remaining(args[0], s.now, 1000)),
            .pttl => try resp.integer(out, gpa, s.db.remaining(args[0], s.now, 1)),
            .publish => try resp.integer(out, gpa, try s.publish(args[0], args[1])),
            .subscribe => for (args) |name| {
                try s.join(conn, name);
                try s.confirm("subscribe", name, conn);
            },
            .unsubscribe => {
                if (args.len == 0 and !subscribed) return s.confirm("unsubscribe", null, conn);
                if (args.len == 0) while (conn.channels.count() > 0) {
                    const name = try gpa.dupe(u8, conn.channels.keys()[0]);
                    defer gpa.free(name);
                    s.leave(conn, name);
                    try s.confirm("unsubscribe", name, conn);
                };
                for (args) |name| {
                    s.leave(conn, name);
                    try s.confirm("unsubscribe", name, conn);
                }
            },
        }
    }

    /// The deadline that SET's options give: none, or `EX` seconds or `PX`
    /// milliseconds from now.
    fn expiry(s: *const Server, options: []const []const u8) error{ Syntax, NotInteger, BadExpiry }!?i64 {
        if (options.len == 0) return null;
        if (options.len != 2) return error.Syntax;
        const n = resp.parseInt(options[1]) orelse return error.NotInteger;
        const seconds = std.ascii.eqlIgnoreCase(options[0], "ex");
        if (!seconds and !std.ascii.eqlIgnoreCase(options[0], "px")) return error.Syntax;
        if (n < 1 or n > @as(i64, if (seconds) max_ttl_seconds else max_ttl_millis)) return error.BadExpiry;
        return s.now + if (seconds) n * 1000 else n;
    }

    fn confirm(s: *Server, kind: []const u8, name: ?[]const u8, conn: *const Conn) !void {
        try s.reply.appendSlice(s.gpa, "*3\r\n");
        try resp.bulk(&s.reply, s.gpa, kind);
        if (name) |text| try resp.bulk(&s.reply, s.gpa, text) else try s.reply.appendSlice(s.gpa, "$-1\r\n");
        try resp.integer(&s.reply, s.gpa, @intCast(conn.channels.count()));
    }

    fn join(s: *Server, conn: *Conn, name: []const u8) !void {
        if (conn.channels.contains(name)) return;
        const channel = try s.channels.getOrPut(s.gpa, name);
        if (!channel.found_existing) {
            errdefer s.channels.removeByPtr(channel.key_ptr);
            channel.key_ptr.* = try s.gpa.dupe(u8, name);
            channel.value_ptr.* = .empty;
        }
        try channel.value_ptr.put(s.gpa, conn, {});
        try conn.channels.put(s.gpa, channel.key_ptr.*, {});
    }

    /// Ends a subscription, if there is one, and drops a channel nobody is
    /// left on.
    fn leave(s: *Server, conn: *Conn, name: []const u8) void {
        const channel = s.channels.getEntry(name) orelse return;
        if (!channel.value_ptr.swapRemove(conn)) return;
        const key = channel.key_ptr.*;
        if (!conn.done) _ = conn.channels.swapRemove(key);
        if (channel.value_ptr.count() > 0) return;
        channel.value_ptr.deinit(s.gpa);
        s.channels.removeByPtr(channel.key_ptr);
        s.gpa.free(key);
    }

    /// Sends a message to a channel's subscribers and gives how many.
    fn publish(s: *Server, name: []const u8, data: []const u8) !i64 {
        const channel = s.channels.getPtr(name) orelse return 0;
        s.message.clearRetainingCapacity();
        try s.message.appendSlice(s.gpa, "*3\r\n$7\r\nmessage\r\n");
        try resp.bulk(&s.message, s.gpa, name);
        try resp.bulk(&s.message, s.gpa, data);
        var n: i64 = 0;
        // `send` closes nothing, so the list stays as it is.
        for (channel.keys()) |conn| {
            if (conn.done or conn.out.items.len > slow_subscriber) continue;
            try s.send(conn, s.message.items);
            n += 1;
        }
        return n;
    }
};

fn ignore(sig: c.SIG) void {
    std.posix.sigaction(sig, &.{
        .handler = .{ .handler = std.posix.SIG.IGN },
        .mask = std.posix.sigemptyset(),
        .flags = 0,
    }, null);
}

fn failed(comptime call: []const u8) error{SystemCall} {
    std.debug.print("{s}: {s}\n", .{ call, @tagName(c.errno(@as(c_int, -1))) });
    return error.SystemCall;
}

fn setNonblocking(fd: c.fd_t) !void {
    const flags = c.fcntl(fd, c.F.GETFL, @as(c_int, 0));
    const nonblock: c_int = @bitCast(c.O{ .NONBLOCK = true });
    if (flags < 0 or c.fcntl(fd, c.F.SETFL, flags | nonblock) < 0) return failed("fcntl");
}

/// A clock that only goes forward, in milliseconds.
fn millis() i64 {
    var t: c.timespec = undefined;
    // The one macOS reads without a system call.
    _ = c.clock_gettime(if (builtin.os.tag == .macos) .UPTIME_RAW else .MONOTONIC, &t);
    return t.sec * 1000 + @divTrunc(t.nsec, 1_000_000);
}

const testing = std.testing;

/// A server on a port of its own, run by a thread, and clients of it.
const Harness = struct {
    server: Server,
    thread: std.Thread,

    fn start(h: *Harness, max_keys: usize) !void {
        h.server = try Server.init(testing.allocator, 0, max_keys);
        h.thread = try std.Thread.spawn(.{}, serve, .{&h.server});
    }

    fn serve(s: *Server) void {
        s.run() catch |e| std.debug.panic("run: {t}", .{e});
    }

    fn stop(h: *Harness) void {
        h.server.stopping.store(true, .release);
        const last = h.connect() catch @panic("connect"); // One more event.
        h.thread.join();
        _ = c.close(last);
        h.server.deinit();
    }

    fn connect(h: *Harness) !c.fd_t {
        const fd = c.socket(c.AF.INET, c.SOCK.STREAM, 0);
        const addr: c.sockaddr.in = .{
            .port = std.mem.nativeToBig(u16, h.server.port),
            .addr = std.mem.nativeToBig(u32, 0x7F000001),
        };
        if (c.connect(fd, @ptrCast(&addr), @sizeOf(c.sockaddr.in)) != 0) return error.Connect;
        const wait: c.timeval = .{ .sec = 10, .usec = 0 };
        _ = c.setsockopt(fd, c.SOL.SOCKET, c.SO.RCVTIMEO, &wait, @sizeOf(c.timeval));
        return fd;
    }
};

fn say(fd: c.fd_t, text: []const u8) !void {
    var at: usize = 0;
    while (at < text.len) {
        const n = c.write(fd, text[at..].ptr, text.len - at);
        if (n <= 0) return error.Write;
        at += @intCast(n);
    }
}

fn hear(fd: c.fd_t, want: []const u8) !void {
    const got = try testing.allocator.alloc(u8, want.len);
    defer testing.allocator.free(got);
    var at: usize = 0;
    while (at < got.len) {
        const n = c.read(fd, got[at..].ptr, got.len - at);
        if (n <= 0) break;
        at += @intCast(n);
    }
    try testing.expectEqualStrings(want, got[0..at]);
}

fn hearEnd(fd: c.fd_t) !void {
    var byte: [1]u8 = undefined;
    try testing.expectEqual(0, c.read(fd, &byte, 1));
}

test "commands, pipelined and inline" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    try say(fd, "PING\r\nset k v\r\nGet k\r\nget none\r\nexists k k x\r\ndel k x\r\nttl k\r\nping hi\r\n");
    try hear(fd, "+PONG\r\n+OK\r\n$1\r\nv\r\n$-1\r\n:2\r\n:1\r\n:-2\r\n$2\r\nhi\r\n");
}

test "a command split at every byte" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    for ("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$4\r\na\r\nb\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n") |byte| try say(fd, &.{byte});
    try hear(fd, "+OK\r\n$4\r\na\r\nb\r\n");
}

test "errors are replies" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    try say(fd, "NOPE\r\nget\r\nset k\r\nset k v ex\r\nset k v ex x\r\nset k v px 0\r\nset k v zz 1\r\n*0\r\n*-1\r\n*2\r\n$3\r\nget\r\n:1\r\n");
    try hear(fd, "-ERR unknown command 'nope'\r\n" ++
        "-ERR wrong number of arguments for 'get' command\r\n" ++
        "-ERR wrong number of arguments for 'set' command\r\n" ++
        "-ERR syntax error\r\n" ++
        "-ERR value is not an integer or out of range\r\n" ++
        "-ERR invalid expire time in 'set' command\r\n" ++
        "-ERR syntax error\r\n" ++
        "-ERR empty command\r\n" ++
        "-ERR Protocol error: expected an array of bulk strings\r\n" ++
        "-ERR Protocol error: expected a bulk string\r\n");
}

test "bytes that are not RESP get one error, then the end" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    try say(fd, "PING\r\n*x\r\n");
    try hear(fd, "+PONG\r\n-ERR Protocol error: invalid length 'x'\r\n");
    try hearEnd(fd);
}

test "a key goes at its deadline with no command to notice it" {
    var h: Harness = undefined;
    try h.start(0);
    const fd = try h.connect();
    defer _ = c.close(fd);
    try say(fd, "set gone v px 30\r\nset kept v\r\n");
    try hear(fd, "+OK\r\n+OK\r\n");
    const wait: c.timespec = .{ .sec = 0, .nsec = 100_000_000 };
    _ = c.nanosleep(&wait, null);
    h.server.stopping.store(true, .release);
    const last = try h.connect();
    defer _ = c.close(last);
    h.thread.join();
    defer h.server.deinit();
    try testing.expectEqual(1, h.server.db.data.count());
}

test "publish, subscribe and unsubscribe" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const sub = try h.connect();
    defer _ = c.close(sub);
    const other = try h.connect();
    const talk = try h.connect();
    defer _ = c.close(talk);
    try say(other, "subscribe a\r\n");
    try hear(other, "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n");
    try say(sub, "subscribe a b a\r\n");
    try hear(sub, "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\nb\r\n:2\r\n*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:2\r\n");
    try say(talk, "publish a hi\r\npublish b yo\r\npublish c no\r\n");
    try hear(talk, ":2\r\n:1\r\n:0\r\n");
    try hear(sub, "*3\r\n$7\r\nmessage\r\n$1\r\na\r\n$2\r\nhi\r\n*3\r\n$7\r\nmessage\r\n$1\r\nb\r\n$2\r\nyo\r\n");
    try say(sub, "ping\r\nget k\r\nunsubscribe a\r\nunsubscribe\r\nunsubscribe\r\nget k\r\n");
    try hear(sub, "*2\r\n$4\r\npong\r\n$0\r\n\r\n" ++
        "-ERR Can't execute 'get': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n" ++
        "*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:1\r\n*3\r\n$11\r\nunsubscribe\r\n$1\r\nb\r\n:0\r\n*3\r\n$11\r\nunsubscribe\r\n$-1\r\n:0\r\n$-1\r\n");
    // `other` goes without a word; its subscription goes with it.
    _ = c.close(other);
    try say(talk, "ping\r\n");
    try hear(talk, "+PONG\r\n");
}

// More replies than the sockets hold, to a client that first only writes.
test "a client that is slow to read gets every reply" {
    var h: Harness = undefined;
    try h.start(0);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    const value = try testing.allocator.alloc(u8, 300_000);
    defer testing.allocator.free(value);
    for (value, 0..) |*byte, i| byte.* = 'a' + @as(u8, @intCast(i % 26));
    var ask: Buffer = .empty;
    defer ask.deinit(testing.allocator);
    try ask.appendSlice(testing.allocator, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n");
    try resp.bulk(&ask, testing.allocator, value);
    for (0..100) |_| try ask.appendSlice(testing.allocator, "get k\r\n");
    try ask.appendSlice(testing.allocator, "ping\r\n");
    try say(fd, ask.items);
    try hear(fd, "+OK\r\n");
    var one: Buffer = .empty;
    defer one.deinit(testing.allocator);
    try resp.bulk(&one, testing.allocator, value);
    for (0..100) |_| try hear(fd, one.items);
    try hear(fd, "+PONG\r\n");
}

test "the key limit holds over a connection" {
    var h: Harness = undefined;
    try h.start(2);
    defer h.stop();
    const fd = try h.connect();
    defer _ = c.close(fd);
    try say(fd, "set a 1\r\nset b 2\r\nget a\r\nset c 3\r\nexists a b c\r\nget b\r\n");
    try hear(fd, "+OK\r\n+OK\r\n$1\r\n1\r\n+OK\r\n:2\r\n$-1\r\n");
}
