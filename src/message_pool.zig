const std = @import("std");

pub const QueueLimits = struct {
    max_bytes: usize,
    max_messages: usize,

    pub fn remaining(self: QueueLimits, used: QueueLimits) QueueLimits {
        return .{ .max_bytes = self.max_bytes - used.max_bytes, .max_messages = self.max_messages - used.max_messages };
    }

    pub fn intersect(self: QueueLimits, other: QueueLimits) QueueLimits {
        return .{ .max_bytes = @min(self.max_bytes, other.max_bytes), .max_messages = @min(self.max_messages, other.max_messages) };
    }

    pub fn fits(self: QueueLimits, len: usize) bool {
        return self.max_messages != 0 and len <= self.max_bytes;
    }
};

pub const Usage = struct {
    channel: *QueueLimits,
    peer: *QueueLimits,
    total: *QueueLimits,

    pub fn charge(self: Usage, len: usize) void {
        for ([_]*QueueLimits{ self.channel, self.peer, self.total }) |used| {
            used.max_bytes += len;
            used.max_messages += 1;
        }
    }

    pub fn release(self: Usage, len: usize) void {
        for ([_]*QueueLimits{ self.channel, self.peer, self.total }) |used| {
            used.max_bytes -= len;
            used.max_messages -= 1;
        }
    }
};

pub const empty: QueueLimits = .{ .max_bytes = 0, .max_messages = 0 };

pub const Handle = struct { slot: usize, generation: u64 };

/// Reuse storage for gameplay messages without reserving a full packet per slot.
pub const inline_payload_limit = 256;

/// Stable storage. Each occupied slot owns one payload and can belong to one list.
pub fn Pool(comptime T: type, comptime inline_capacity: usize) type {
    return struct {
        const Self = @This();
        const Slot = struct {
            generation: u64 = 0,
            value: ?T = null,
            data: []u8 = &.{},
            inline_data: [inline_capacity]u8 = undefined,
            next: ?usize = null,
            prev: ?usize = null,
        };
        pub const List = struct { head: ?usize = null, tail: ?usize = null };

        slots: []Slot = &.{},
        free: ?usize = null,

        pub fn init(self: *Self, allocator: std.mem.Allocator, count: usize) !void {
            if (self.slots.len != 0) return;
            const slots = try allocator.alloc(Slot, count);
            for (slots, 0..) |*slot, i| slot.* = .{ .next = if (i + 1 < count) i + 1 else null };
            self.slots = slots;
            self.free = 0;
        }

        pub fn insert(self: *Self, allocator: std.mem.Allocator, len: usize, value: T) std.mem.Allocator.Error!Handle {
            const i = self.free.?;
            const slot = &self.slots[i];
            const bytes = try allocatePayload(slot, allocator, len);
            self.free = slot.next;
            slot.next = null;
            slot.generation +%= 1;
            slot.value = value;
            slot.data = bytes;
            return self.handle(i);
        }

        /// A failed allocation leaves the old payload and metadata intact.
        pub fn replace(self: *Self, allocator: std.mem.Allocator, h: Handle, bytes: []const u8, value: T) std.mem.Allocator.Error!void {
            _ = self.get(h).?;
            const slot = &self.slots[h.slot];
            const new_data = try allocatePayload(slot, allocator, bytes.len);
            @memmove(new_data, bytes);
            freePayload(slot, allocator);
            slot.data = new_data;
            slot.value = value;
        }

        pub fn remove(self: *Self, allocator: std.mem.Allocator, h: Handle) void {
            _ = self.get(h).?;
            const slot = &self.slots[h.slot];
            freePayload(slot, allocator);
            slot.data = &.{};
            slot.value = null;
            slot.next = self.free;
            self.free = h.slot;
        }

        pub fn handle(self: *const Self, i: usize) Handle {
            return .{ .slot = i, .generation = self.slots[i].generation };
        }

        pub fn get(self: *Self, h: Handle) ?*T {
            if (h.slot >= self.slots.len) return null;
            const slot = &self.slots[h.slot];
            if (slot.generation != h.generation or slot.value == null) return null;
            return &slot.value.?;
        }

        pub fn data(self: *const Self, h: Handle) ?[]const u8 {
            if (h.slot >= self.slots.len) return null;
            const slot = &self.slots[h.slot];
            if (slot.generation != h.generation) return null;
            if (slot.value == null) return null;
            return slot.data;
        }

        pub fn writableData(self: *Self, h: Handle) []u8 {
            _ = self.get(h).?;
            return self.slots[h.slot].data;
        }

        fn allocatePayload(slot: *Slot, allocator: std.mem.Allocator, len: usize) std.mem.Allocator.Error![]u8 {
            if (len <= inline_capacity) return slot.inline_data[0..len];
            return allocator.alloc(u8, len);
        }

        fn freePayload(slot: *const Slot, allocator: std.mem.Allocator) void {
            if (slot.data.len > inline_capacity) allocator.free(slot.data);
        }

        pub fn next(self: *const Self, i: usize) ?usize {
            return self.slots[i].next;
        }

        pub fn append(self: *Self, list: *List, h: Handle) void {
            const slot = &self.slots[h.slot];
            slot.prev = list.tail;
            slot.next = null;
            if (list.tail) |tail| self.slots[tail].next = h.slot else list.head = h.slot;
            list.tail = h.slot;
        }

        pub fn unlink(self: *Self, list: *List, h: Handle) void {
            const slot = &self.slots[h.slot];
            if (slot.prev) |prev| self.slots[prev].next = slot.next else list.head = slot.next;
            if (slot.next) |following| self.slots[following].prev = slot.prev else list.tail = slot.prev;
            slot.prev = null;
            slot.next = null;
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            for (self.slots) |*slot| freePayload(slot, allocator);
            allocator.free(self.slots);
            self.* = .{};
        }
    };
}
