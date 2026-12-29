const std = @import("std");

pub fn PayloadPool(comptime cap: usize, comptime max_len: usize) type {
    comptime {
        if (cap == 0)
            @compileError("PayloadPool capacity must be greater than zero");
    }

    // Keep references no wider than this configuration needs.
    const SlotIndex = std.math.IntFittingRange(0, cap - 1);

    return struct {
        const Self = @This();

        pub const Ref = struct {
            slot: SlotIndex,
        };

        const Slot = struct {
            // Singly-linked free list embedded directly in the slot array.
            next_free: ?SlotIndex = null,
            used: bool = false,
            len: usize = 0,
            data: [max_len]u8 = undefined,
            heap: ?[]u8 = null,
        };

        slots: [cap]Slot,
        // Head of the free list; null means the pool is exhausted.
        free_head: ?SlotIndex,
        free_count: usize,

        pub fn init() Self {
            var self = Self{
                .slots = undefined,
                .free_head = 0,
                .free_count = cap,
            };

            // Link every slot into the initial free list once up front.
            for (&self.slots, 0..) |*slot, i| {
                slot.* = .{
                    .next_free = if (i + 1 < cap) @as(SlotIndex, @intCast(i + 1)) else null,
                };
            }

            return self;
        }

        /// O(1) inline copy for packets up to `max_len` (no allocator).
        pub fn allocCopy(self: *Self, src: []const u8) ?Ref {
            const slot_idx = self.free_head orelse return null;
            const slot = &self.slots[slot_idx];
            self.free_head = slot.next_free;
            self.free_count -= 1;

            const len = @min(src.len, max_len);
            slot.used = true;
            slot.next_free = null;
            slot.len = len;
            slot.heap = null;
            @memcpy(slot.data[0..len], src[0..len]);
            return .{ .slot = slot_idx };
        }

        /// Allocate storage of any size: inline when `len <= max_len`, heap slice when larger.
        pub fn alloc(self: *Self, allocator: std.mem.Allocator, len: usize) error{ PoolFull, OutOfMemory }!Ref {
            const slot_idx = self.free_head orelse return error.PoolFull;
            const slot = &self.slots[slot_idx];
            const heap: ?[]u8 = if (len > max_len) try allocator.alloc(u8, len) else null;

            self.free_head = slot.next_free;
            self.free_count -= 1;
            slot.used = true;
            slot.next_free = null;
            slot.len = len;
            slot.heap = heap;
            return .{ .slot = slot_idx };
        }

        /// Allocate storage of any size and copy `src` into it.
        pub fn allocCopyAny(self: *Self, allocator: std.mem.Allocator, src: []const u8) error{ PoolFull, OutOfMemory }!Ref {
            const ref = try self.alloc(allocator, src.len);
            @memcpy(self.writable(ref), src);
            return ref;
        }

        /// Release an inline slot (no allocator needed; used by raw state machines).
        pub fn release(self: *Self, ref: Ref) void {
            const slot = &self.slots[ref.slot];
            std.debug.assert(slot.heap == null);
            slot.used = false;
            slot.len = 0;
            slot.next_free = self.free_head;
            self.free_head = ref.slot;
            self.free_count += 1;
        }

        /// Release any slot (inline or heap-backed).
        pub fn free(self: *Self, allocator: std.mem.Allocator, ref: Ref) void {
            const slot = &self.slots[ref.slot];
            if (slot.heap) |buf| {
                allocator.free(buf);
                slot.heap = null;
            }
            self.release(ref);
        }

        pub fn slice(self: *const Self, ref: Ref) []const u8 {
            const slot = &self.slots[ref.slot];
            if (slot.heap) |buf| return buf;
            return slot.data[0..slot.len];
        }

        pub fn writable(self: *Self, ref: Ref) []u8 {
            const slot = &self.slots[ref.slot];
            if (slot.heap) |buf| return buf;
            return slot.data[0..slot.len];
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            for (&self.slots) |*slot| {
                if (slot.heap) |buf| {
                    allocator.free(buf);
                    slot.heap = null;
                }
            }
            self.* = Self.init();
        }
    };
}
