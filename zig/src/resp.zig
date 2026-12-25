//! RESP2: parses requests in place and appends replies to a buffer.
//! Parsing copies nothing: a request's words are slices of the bytes read,
//! good until those bytes go.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Buffer = std.ArrayList(u8);

/// How deep arrays may nest. No command nests them; this keeps a hostile
/// request from using up the stack.
const max_depth = 32;

/// Parses one request after another, reusing its memory.
pub const Parser = struct {
    /// The words of the last request, each a slice of its buffer.
    words: std.ArrayList([]const u8) = .empty,
    /// Whether the last request held something other than bulk strings.
    not_bulk: bool = false,
    /// Whether the last request was the null array.
    not_array: bool = false,
    /// Why the last request was not RESP, after `error.Protocol`.
    message: Buffer = .empty,

    pub const Error = error{Protocol} || Allocator.Error;

    pub fn deinit(p: *Parser, gpa: Allocator) void {
        p.words.deinit(gpa);
        p.message.deinit(gpa);
    }

    /// Parses the request at `from`: a RESP array, or an inline command
    /// (`PING\r\n`), whose words are split on spaces. Gives where the next
    /// request starts, or null when `buf` ends before this one does.
    pub fn request(p: *Parser, gpa: Allocator, buf: []const u8, from: usize) Error!?usize {
        p.words.clearRetainingCapacity();
        p.not_bulk = false;
        p.not_array = false;
        var at = from;
        while (at < buf.len) {
            if (buf[at] == '*') return p.item(gpa, buf, at, 0);
            const end = std.mem.indexOfScalarPos(u8, buf, at, '\n') orelse return null;
            const line = std.mem.trimEnd(u8, buf[at..end], "\r");
            var words = std.mem.tokenizeScalar(u8, line, ' ');
            while (words.next()) |word| try p.words.append(gpa, word);
            at = end + 1;
            // Blank lines are skipped, as Redis does.
            if (p.words.items.len > 0) return at;
        }
        return null;
    }

    fn item(p: *Parser, gpa: Allocator, buf: []const u8, at: usize, depth: usize) Error!?usize {
        if (at >= buf.len) return null;
        const end = findCrlf(buf, at + 1) orelse return null;
        const line = buf[at + 1 .. end];
        const next = end + 2;
        switch (buf[at]) {
            '$' => {
                const size = parseInt(line) orelse return p.bad(gpa, "invalid length '{s}'", .{line});
                if (size == -1) {
                    p.not_bulk = true;
                    return next;
                }
                if (size < 0) return p.bad(gpa, "invalid length '{s}'", .{line});
                const len: usize = @intCast(size);
                const left = buf.len - next;
                if (left < 2 or left - 2 < len) return null;
                const stop = next + len;
                if (buf[stop] != '\r' or buf[stop + 1] != '\n')
                    return p.bad(gpa, "expected CRLF after bulk data", .{});
                if (depth == 1) try p.words.append(gpa, buf[next..stop]);
                return stop + 2;
            },
            '*' => {
                const count = parseInt(line) orelse return p.bad(gpa, "invalid length '{s}'", .{line});
                if (depth > 0) p.not_bulk = true;
                if (count == -1) {
                    if (depth == 0) p.not_array = true;
                    return next;
                }
                if (count < 0) return p.bad(gpa, "invalid length '{s}'", .{line});
                if (depth == max_depth) return p.bad(gpa, "arrays nested too deep", .{});
                var from = next;
                for (0..@intCast(count)) |_| from = try p.item(gpa, buf, from, depth + 1) orelse return null;
                return from;
            },
            ':' => {
                if (parseInt(line) == null) return p.bad(gpa, "invalid integer '{s}'", .{line});
                p.not_bulk = true;
                return next;
            },
            '+', '-' => {
                p.not_bulk = true;
                return next;
            },
            else => |kind| return p.bad(gpa, "unknown type byte {d}", .{kind}),
        }
    }

    fn bad(p: *Parser, gpa: Allocator, comptime text: []const u8, args: anytype) Error {
        p.message.clearRetainingCapacity();
        try p.message.print(gpa, text, args);
        return error.Protocol;
    }
};

/// The first CR LF at or after `from`. A plain loop: the lines looked for
/// are a few digits long.
fn findCrlf(buf: []const u8, from: usize) ?usize {
    var i = from;
    while (i + 1 < buf.len) : (i += 1) {
        if (buf[i] == '\r' and buf[i + 1] == '\n') return i;
    }
    return null;
}

/// A decimal integer. `std.fmt.parseInt` would also take `1_000`.
pub fn parseInt(text: []const u8) ?i64 {
    const signed = text.len > 0 and (text[0] == '-' or text[0] == '+');
    const digits = text[@intFromBool(signed)..];
    if (digits.len == 0) return null;
    const negative = signed and text[0] == '-';
    var n: i64 = 0;
    for (digits) |c| {
        if (c < '0' or c > '9') return null;
        const d: i64 = c - '0';
        n = std.math.mul(i64, n, 10) catch return null;
        n = (if (negative) std.math.sub(i64, n, d) else std.math.add(i64, n, d)) catch return null;
    }
    return n;
}

/// `kind`, `n` and CR LF: an integer, or the header of a bulk or an array.
pub fn header(out: *Buffer, gpa: Allocator, kind: u8, n: i64) !void {
    var text: [24]u8 = undefined;
    const digits = std.fmt.bufPrint(&text, "{d}\r\n", .{n}) catch unreachable;
    try out.ensureUnusedCapacity(gpa, digits.len + 1);
    out.appendAssumeCapacity(kind);
    out.appendSliceAssumeCapacity(digits);
}

pub fn bulk(out: *Buffer, gpa: Allocator, data: []const u8) !void {
    try out.ensureUnusedCapacity(gpa, data.len + 32);
    try header(out, gpa, '$', @intCast(data.len));
    out.appendSliceAssumeCapacity(data);
    out.appendSliceAssumeCapacity("\r\n");
}

pub fn integer(out: *Buffer, gpa: Allocator, n: i64) !void {
    try header(out, gpa, ':', n);
}

const testing = std.testing;

fn expectWords(buf: []const u8, words: []const []const u8, next: usize) !void {
    var p: Parser = .{};
    defer p.deinit(testing.allocator);
    try testing.expectEqual(next, (try p.request(testing.allocator, buf, 0)).?);
    try testing.expectEqual(words.len, p.words.items.len);
    for (words, p.words.items) |want, got| try testing.expectEqualStrings(want, got);
}

fn expectBad(buf: []const u8, message: []const u8) !void {
    var p: Parser = .{};
    defer p.deinit(testing.allocator);
    try testing.expectError(error.Protocol, p.request(testing.allocator, buf, 0));
    try testing.expectEqualStrings(message, p.message.items);
}

test "requests, inline or RESP" {
    try expectWords("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", &.{ "GET", "k" }, 20);
    try expectWords("*1\r\n$4\r\na\r\nb\r\n", &.{"a\r\nb"}, 14);
    try expectWords("*1\r\n$0\r\n\r\n", &.{""}, 10);
    try expectWords("*0\r\n", &.{}, 4);
    try expectWords("PING\r\n", &.{"PING"}, 6);
    try expectWords("\r\n set  a b\n", &.{ "set", "a", "b" }, 12);
}

test "every short prefix asks for more" {
    var p: Parser = .{};
    defer p.deinit(testing.allocator);
    const full = "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n";
    for (0..full.len) |cut|
        try testing.expectEqual(null, try p.request(testing.allocator, full[0..cut], 0));
}

test "bytes that are not RESP" {
    try expectBad("*x\r\n", "invalid length 'x'");
    try expectBad("*-2\r\n", "invalid length '-2'");
    try expectBad("*1\r\n$1_0\r\n", "invalid length '1_0'");
    try expectBad("*1\r\n$1\r\nabc\r\n", "expected CRLF after bulk data");
    try expectBad("*1\r\n?x\r\n", "unknown type byte 63");
    try expectBad("*1\r\n:x\r\n", "invalid integer 'x'");
    var deep: Buffer = .empty;
    defer deep.deinit(testing.allocator);
    for (0..40) |_| try deep.appendSlice(testing.allocator, "*1\r\n");
    try expectBad(deep.items, "arrays nested too deep");
}

test "a length near the integer limit is only a short buffer" {
    var p: Parser = .{};
    defer p.deinit(testing.allocator);
    try testing.expectEqual(null, try p.request(testing.allocator, "*1\r\n$9223372036854775807\r\nab\r\n", 0));
    try expectBad("*1\r\n$9223372036854775808\r\n", "invalid length '9223372036854775808'");
}

test "any bytes parse, fail or ask for more" {
    var prng = std.Random.DefaultPrng.init(1);
    const random = prng.random();
    var p: Parser = .{};
    defer p.deinit(testing.allocator);
    const alphabet = "*$:+-\r\n\r\n0123 a";
    for (0..50_000) |_| {
        var buf: [48]u8 = undefined;
        const text = buf[0..random.uintLessThan(usize, buf.len + 1)];
        for (text) |*c| c.* = alphabet[random.uintLessThan(usize, alphabet.len)];
        const next = p.request(testing.allocator, text, 0) catch |e| {
            try testing.expectEqual(error.Protocol, e);
            continue;
        } orelse continue;
        try testing.expect(next > 0 and next <= text.len);
    }
}
