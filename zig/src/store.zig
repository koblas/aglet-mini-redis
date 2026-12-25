//! The keyspace. Every entry is one allocation of its own with its links
//! in it: its place in the least-recently-used list and in the heap of
//! deadlines. So a GET allocates nothing, and nothing in either index is
//! ever stale. Time is a parameter, in milliseconds on the server's clock.

const std = @import("std");
const Allocator = std.mem.Allocator;

pub const Entry = struct {
    key: []u8,
    value: []u8,
    deadline: ?i64 = null,
    /// Its index in `Db.deadlines`, while it has a deadline.
    slot: usize = 0,
    use: std.DoublyLinkedList.Node = .{},
};

pub const Db = struct {
    gpa: Allocator,
    /// The most keys held; 0 for no limit. A new key past it evicts the
    /// least recently used.
    limit: usize = 0,
    data: std.StringHashMapUnmanaged(*Entry) = .empty,
    /// A binary heap, the earliest deadline first.
    deadlines: std.ArrayList(*Entry) = .empty,
    /// The most recently used first.
    recency: std.DoublyLinkedList = .{},

    pub fn deinit(db: *Db) void {
        var entries = db.data.valueIterator();
        while (entries.next()) |e| db.free(e.*);
        db.data.deinit(db.gpa);
        db.deadlines.deinit(db.gpa);
    }

    fn free(db: *Db, e: *Entry) void {
        db.gpa.free(e.key);
        db.gpa.free(e.value);
        db.gpa.destroy(e);
    }

    /// The entry of `key`, unless it is missing or has expired by `now`.
    fn live(db: *const Db, key: []const u8, now: i64) ?*Entry {
        const e = db.data.get(key) orelse return null;
        if (e.deadline) |at| if (at <= now) return null;
        return e;
    }

    fn touch(db: *Db, e: *Entry) void {
        if (db.recency.first == &e.use) return;
        db.recency.remove(&e.use);
        db.recency.prepend(&e.use);
    }

    fn forget(db: *Db, e: *Entry) void {
        _ = db.data.remove(e.key);
        db.recency.remove(&e.use);
        db.setDeadline(e, null) catch unreachable; // Clearing never allocates.
        db.free(e);
    }

    /// The value of `key`, which counts as a use. It is good until the
    /// keyspace next changes.
    pub fn get(db: *Db, key: []const u8, now: i64) ?[]const u8 {
        const e = db.live(key, now) orelse return null;
        db.touch(e);
        return e.value;
    }

    pub fn put(db: *Db, key: []const u8, value: []const u8, deadline: ?i64) Allocator.Error!void {
        if (db.data.get(key)) |e| {
            if (e.value.len != value.len) {
                const room = try db.gpa.alloc(u8, value.len);
                db.gpa.free(e.value);
                e.value = room;
            }
            @memcpy(e.value, value);
            try db.setDeadline(e, deadline);
            return db.touch(e);
        }
        while (db.limit > 0 and db.data.count() >= db.limit)
            db.forget(@fieldParentPtr("use", db.recency.last.?));
        const e = try db.gpa.create(Entry);
        errdefer db.gpa.destroy(e);
        e.* = .{ .key = try db.gpa.dupe(u8, key), .value = &.{} };
        errdefer db.gpa.free(e.key);
        e.value = try db.gpa.dupe(u8, value);
        errdefer db.gpa.free(e.value);
        try db.data.ensureUnusedCapacity(db.gpa, 1);
        try db.setDeadline(e, deadline);
        db.data.putAssumeCapacityNoClobber(e.key, e);
        db.recency.prepend(&e.use);
    }

    /// Whether `key` was there to delete.
    pub fn del(db: *Db, key: []const u8, now: i64) bool {
        const e = db.data.get(key) orelse return false;
        const present = db.live(key, now) != null;
        db.forget(e);
        return present;
    }

    pub fn exists(db: *const Db, key: []const u8, now: i64) bool {
        return db.live(key, now) != null;
    }

    /// TTL's answer: -2 for no key, -1 for no expiry, else the time left in
    /// `unit` milliseconds, rounded to nearest as Redis does.
    pub fn remaining(db: *const Db, key: []const u8, now: i64, unit: i64) i64 {
        const e = db.live(key, now) orelse return -2;
        const at = e.deadline orelse return -1;
        return @divTrunc(at - now + @divTrunc(unit, 2), unit);
    }

    /// Removes every key whose deadline is `now` or earlier.
    pub fn purge(db: *Db, now: i64) void {
        while (db.nextDeadline()) |at| {
            if (at > now) return;
            db.forget(db.deadlines.items[0]);
        }
    }

    pub fn nextDeadline(db: *const Db) ?i64 {
        if (db.deadlines.items.len == 0) return null;
        return db.deadlines.items[0].deadline;
    }

    /// Sets or clears an entry's deadline, and moves it in the heap.
    fn setDeadline(db: *Db, e: *Entry, deadline: ?i64) Allocator.Error!void {
        if (deadline) |at| {
            if (e.deadline == null) {
                try db.deadlines.append(db.gpa, e);
                e.slot = db.deadlines.items.len - 1;
            }
            e.deadline = at;
            db.settle(e.slot);
        } else if (e.deadline != null) {
            const slot = e.slot;
            const last = db.deadlines.pop().?;
            if (last != e) {
                db.deadlines.items[slot] = last;
                last.slot = slot;
                db.settle(slot);
            }
            e.deadline = null;
        }
    }

    /// Moves the entry at `from` up or down until the heap is in order.
    fn settle(db: *Db, from: usize) void {
        const heap = db.deadlines.items;
        var i = from;
        while (i > 0 and heap[i].deadline.? < heap[(i - 1) / 2].deadline.?) {
            swap(heap, i, (i - 1) / 2);
            i = (i - 1) / 2;
        }
        while (true) {
            var least = i;
            for ([_]usize{ 2 * i + 1, 2 * i + 2 }) |child| {
                if (child < heap.len and heap[child].deadline.? < heap[least].deadline.?) least = child;
            }
            if (least == i) return;
            swap(heap, i, least);
            i = least;
        }
    }

    fn swap(heap: []*Entry, a: usize, b: usize) void {
        std.mem.swap(*Entry, &heap[a], &heap[b]);
        heap[a].slot = a;
        heap[b].slot = b;
    }
};

const testing = std.testing;

test "set, get, overwrite and delete" {
    var db: Db = .{ .gpa = testing.allocator };
    defer db.deinit();
    try testing.expectEqual(null, db.get("k", 0));
    try db.put("k", "one", null);
    try testing.expectEqualStrings("one", db.get("k", 0).?);
    try db.put("k", "", null);
    try testing.expectEqualStrings("", db.get("k", 0).?);
    try testing.expect(db.del("k", 0));
    try testing.expect(!db.del("k", 0));
}

test "a key is gone at its deadline, and purge frees it" {
    var db: Db = .{ .gpa = testing.allocator };
    defer db.deinit();
    try db.put("k", "v", 100);
    try testing.expect(db.exists("k", 99));
    try testing.expect(!db.exists("k", 100));
    try testing.expect(!db.del("missing", 0));
    try testing.expectEqual(100, db.nextDeadline().?);
    db.purge(99);
    try testing.expectEqual(1, db.data.count());
    db.purge(100);
    try testing.expectEqual(0, db.data.count());
    try testing.expectEqual(null, db.nextDeadline());
}

test "a plain set clears the deadline" {
    var db: Db = .{ .gpa = testing.allocator };
    defer db.deinit();
    try db.put("k", "v", 100);
    try db.put("k", "w", null);
    db.purge(1000);
    try testing.expectEqualStrings("w", db.get("k", 1000).?);
}

test "remaining time rounds as Redis does" {
    var db: Db = .{ .gpa = testing.allocator };
    defer db.deinit();
    try db.put("k", "v", 1500);
    try db.put("forever", "v", null);
    try testing.expectEqual(2, db.remaining("k", 0, 1000));
    try testing.expectEqual(1, db.remaining("k", 1, 1000));
    try testing.expectEqual(1500, db.remaining("k", 0, 1));
    try testing.expectEqual(-1, db.remaining("forever", 0, 1000));
    try testing.expectEqual(-2, db.remaining("k", 1500, 1000));
}

test "the least recently used key goes first" {
    var db: Db = .{ .gpa = testing.allocator, .limit = 2 };
    defer db.deinit();
    try db.put("a", "1", null);
    try db.put("b", "2", 50);
    _ = db.get("a", 0);
    _ = db.exists("b", 0); // Not a use.
    try db.put("c", "3", null);
    try testing.expect(db.exists("a", 0) and db.exists("c", 0) and !db.exists("b", 0));
    try testing.expectEqual(null, db.nextDeadline());
}

// Random commands against a plain list kept in order of use.
test "the keyspace agrees with a simple model" {
    const Model = struct { key: u8, value: u8, deadline: ?i64 };
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    for (0..200) |round| {
        var db: Db = .{ .gpa = testing.allocator, .limit = round % 6 };
        defer db.deinit();
        var model: std.ArrayList(Model) = .empty; // The most recently used last.
        defer model.deinit(testing.allocator);
        var now: i64 = 0;
        for (0..200) |_| {
            now += random.uintLessThan(u8, 3);
            db.purge(now);
            var i: usize = 0;
            while (i < model.items.len) {
                const at = model.items[i].deadline orelse std.math.maxInt(i64);
                if (at <= now) _ = model.orderedRemove(i) else i += 1;
            }
            const key = [1]u8{'a' + random.uintLessThan(u8, 8)};
            const found: ?usize = for (model.items, 0..) |m, at| {
                if (m.key == key[0]) break at;
            } else null;
            switch (random.uintLessThan(u8, 5)) {
                0, 1 => {
                    const m: Model = .{
                        .key = key[0],
                        .value = random.int(u8),
                        .deadline = if (random.boolean()) now + 1 + random.uintLessThan(u8, 40) else null,
                    };
                    if (found) |at| {
                        _ = model.orderedRemove(at);
                    } else if (db.limit > 0 and model.items.len >= db.limit) {
                        _ = model.orderedRemove(0);
                    }
                    try model.append(testing.allocator, m);
                    try db.put(&key, &.{m.value}, m.deadline);
                },
                2, 3 => {
                    const got = db.get(&key, now);
                    try testing.expectEqual(found != null, got != null);
                    if (found) |at| {
                        const m = model.orderedRemove(at);
                        try testing.expectEqual(m.value, got.?[0]);
                        try model.append(testing.allocator, m);
                    }
                },
                else => {
                    try testing.expectEqual(found != null, db.del(&key, now));
                    if (found) |at| _ = model.orderedRemove(at);
                },
            }
            try testing.expectEqual(model.items.len, db.data.count());
            var earliest: ?i64 = null;
            for (model.items) |m| {
                try testing.expect(db.exists(&.{m.key}, now));
                if (m.deadline) |at| earliest = @min(at, earliest orelse at);
            }
            try testing.expectEqual(earliest, db.nextDeadline());
        }
    }
}
