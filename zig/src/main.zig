//! Serves the mini-redis command subset on 127.0.0.1.
//!
//!     miniredis --port 6390 --maxkeys 1000

const std = @import("std");
const builtin = @import("builtin");
const parseInt = @import("resp.zig").parseInt;
const Server = @import("server.zig").Server;

pub fn main(init: std.process.Init) !u8 {
    var port: u16 = 6379;
    var max_keys: usize = 0;
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    var i: usize = 1;
    while (i < args.len) : (i += 2) {
        const value = if (i + 1 < args.len) args[i + 1] else "";
        const n = parseInt(value) orelse -1;
        if (std.mem.eql(u8, args[i], "--port")) {
            port = std.math.cast(u16, n) orelse return usage("bad port '{s}'\n", value);
        } else if (std.mem.eql(u8, args[i], "--maxkeys")) {
            max_keys = std.math.cast(usize, n) orelse return usage("bad key limit '{s}'\n", value);
        } else return usage("unknown argument '{s}'\n", args[i]);
    }

    // A debug build checks for leaks and stale pointers. The fast allocator
    // keeps free lists for each thread, and the server has only one.
    const gpa = if (builtin.mode == .debug) init.gpa else std.heap.smp_allocator;
    raiseFileLimit();
    var server = try Server.init(gpa, port, max_keys);
    defer server.deinit();
    try server.stopOnSignals();
    std.debug.print("listening on 127.0.0.1:{d}\n", .{server.port});
    try server.run();
    return 0;
}

fn usage(comptime text: []const u8, value: []const u8) u8 {
    std.debug.print(text, .{value});
    return 2;
}

/// Each connection is a file, and macOS starts a shell's programs with 256.
fn raiseFileLimit() void {
    var limit: std.c.rlimit = undefined;
    if (std.c.getrlimit(.NOFILE, &limit) != 0) return;
    const want = @min(limit.max, 10240); // The most macOS takes by default.
    if (limit.cur >= want) return;
    limit.cur = want;
    _ = std.c.setrlimit(.NOFILE, &limit);
}

test {
    _ = @import("resp.zig");
    _ = @import("store.zig");
    _ = @import("server.zig");
}
