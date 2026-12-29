const std = @import("std");
const packet = @import("../packet.zig");
const ChannelConfig = @import("config.zig").ChannelConfig;
const RingQueue = @import("../ring_buffer.zig").RingQueue;

/// Per-channel outgoing queue and reliable in-flight window.
/// Holds only `Ref` handles into the transport's pool — never owns raw bytes directly.
pub fn SendState(comptime config: ChannelConfig, comptime Ref: type) type {
    const reliable = config.kind == .ReliableOrdered or config.kind == .ReliableUnordered;
    const window = if (reliable) config.send_window else 0;
    const queue_cap = config.send_queue;

    return struct {
        const Self = @This();

        const Pending = struct {
            ref: Ref,
            msg_id: u16,
            fragmented: bool,
            frag_count: u8,
            next_frag: u8 = 0,
            remaining_acks: u8,
        };

        const InFlight = struct {
            msg_idx: usize,
            frag_index: u8,
            seq: u16,
            sent_at: u64,
            retransmitted: bool = false,
        };

        /// Borrowed view passed straight to `serializePayload()` and `socket.sendto()`.
        pub const PacketView = struct {
            msg_idx: usize,
            frag_index: u8,
            header: packet.PayloadHeader,
            data: []const u8,
            retry: bool,
        };

        pending: [queue_cap]?Pending = @splat(null),
        unsent: RingQueue(usize, queue_cap) = .{},

        in_flight: if (reliable) [window]?InFlight else void = if (reliable) @splat(null) else {},
        oldest_seq: u16 = 1,
        next_seq: u16 = 1,
        next_msg_id: u16 = 1,

        pub fn hasSpace(self: *const Self) bool {
            return !self.unsent.isFull() and self.findFreeSlot() != null;
        }

        pub fn enqueue(self: *Self, ref: Ref, fragmented: bool, frag_count: u8) error{QueueFull}!void {
            if (self.unsent.isFull()) return error.QueueFull;
            const idx = self.findFreeSlot() orelse return error.QueueFull;

            const msg_id = if (fragmented) blk: {
                const id = self.next_msg_id;
                self.next_msg_id +%= 1;
                break :blk id;
            } else 0;

            self.pending[idx] = .{
                .ref = ref,
                .msg_id = msg_id,
                .fragmented = fragmented,
                .frag_count = frag_count,
                .remaining_acks = if (reliable) frag_count else 0,
            };
            _ = self.unsent.pushBack(idx);
        }

        pub fn peekNext(self: *const Self, pool: anytype, channel_id: u8, now_ns: u64, rto: u64) ?PacketView {
            // 1. Due retransmissions first (reliable channels only).
            if (comptime reliable) {
                var seq = self.oldest_seq;
                while (seq != self.next_seq) : (seq +%= 1) {
                    const entry = self.in_flight[seq % window] orelse continue;
                    if (now_ns -| entry.sent_at >= rto) {
                        return self.buildView(pool, channel_id, entry.msg_idx, entry.frag_index, seq, true);
                    }
                }
            }

            // 2. Next unsent fragment (for reliable channels, only while window has room).
            const msg_idx = (self.unsent.peekFront() orelse return null).*;
            if (comptime reliable) {
                if (self.next_seq -% self.oldest_seq >= window or self.in_flight[self.next_seq % window] != null) return null;
            }
            const msg = self.pending[msg_idx].?;
            const seq: u16 = if (comptime config.kind == .Unreliable) 0 else self.next_seq;
            return self.buildView(pool, channel_id, msg_idx, msg.next_frag, seq, false);
        }

        pub fn commitSent(self: *Self, view: PacketView, now_ns: u64, pool: anytype, allocator: std.mem.Allocator) void {
            if (comptime reliable) {
                const slot = view.header.seq % window;
                if (view.retry) {
                    self.in_flight[slot].?.sent_at = now_ns;
                    self.in_flight[slot].?.retransmitted = true;
                    return;
                }
                self.in_flight[slot] = .{
                    .msg_idx = view.msg_idx,
                    .frag_index = view.frag_index,
                    .seq = view.header.seq,
                    .sent_at = now_ns,
                };
                self.next_seq +%= 1;
            } else if (comptime config.kind == .UnreliableLatest) {
                self.next_seq +%= 1;
            }

            const msg = &self.pending[view.msg_idx].?;
            msg.next_frag += 1;
            if (msg.next_frag == msg.frag_count) {
                _ = self.unsent.popFront();
                if (comptime !reliable) self.release(view.msg_idx, pool, allocator);
            }
        }

        pub fn handleAck(self: *Self, seq: u16, now_ns: u64, pool: anytype, allocator: std.mem.Allocator) ?u64 {
            if (comptime !reliable) return null;
            const slot = seq % window;
            const entry = self.in_flight[slot] orelse return null;
            if (entry.seq != seq) return null;

            self.in_flight[slot] = null;
            while (self.oldest_seq != self.next_seq and self.in_flight[self.oldest_seq % window] == null) {
                self.oldest_seq +%= 1;
            }

            const msg = &self.pending[entry.msg_idx].?;
            msg.remaining_acks -= 1;
            if (msg.remaining_acks == 0) self.release(entry.msg_idx, pool, allocator);

            return if (entry.retransmitted) null else now_ns -| entry.sent_at;
        }

        fn buildView(self: *const Self, pool: anytype, channel_id: u8, msg_idx: usize, frag_idx: u8, seq: u16, retry: bool) PacketView {
            const msg = self.pending[msg_idx].?;
            const bytes = pool.slice(msg.ref);
            var header: packet.PayloadHeader = .{ .channel_id = channel_id, .seq = seq };
            var slice: []const u8 = bytes;

            if (config.fragment) |cfg| {
                if (msg.fragmented) {
                    const offset = @as(usize, frag_idx) * cfg.fragment_size;
                    slice = bytes[offset..@min(offset + cfg.fragment_size, bytes.len)];
                    header.fragment = .{
                        .msg_id = msg.msg_id,
                        .frag_count = msg.frag_count,
                        .frag_index = frag_idx,
                        .total_size = @intCast(bytes.len),
                    };
                }
            }
            return .{ .msg_idx = msg_idx, .frag_index = frag_idx, .header = header, .data = slice, .retry = retry };
        }

        fn findFreeSlot(self: *const Self) ?usize {
            for (self.pending, 0..) |slot, i| {
                if (slot == null) return i;
            }
            return null;
        }

        fn release(self: *Self, idx: usize, pool: anytype, allocator: std.mem.Allocator) void {
            pool.free(allocator, self.pending[idx].?.ref);
            self.pending[idx] = null;
        }

        pub fn deinit(self: *Self, pool: anytype, allocator: std.mem.Allocator) void {
            for (&self.pending) |*slot| {
                if (slot.*) |msg| pool.free(allocator, msg.ref);
                slot.* = null;
            }
            self.* = .{};
        }
    };
}
