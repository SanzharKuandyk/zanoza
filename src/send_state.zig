const std = @import("std");
const channel = @import("channel.zig");
const packet = @import("packet.zig");
const storage = @import("message_pool.zig");

pub const AdmissionError = error{ WouldBlock, OutOfMemory };

const PendingMessage = struct {
    fragmented: bool,
    count: u16,
    next_fragment: u16 = 0,
    remaining_acks: u16,
    wire_id: ?u16 = null,
};

const InFlight = struct {
    message: storage.Handle,
    fragment_index: u8,
    seq: u16,
    sent_at: u64,
    retransmitted: bool = false,
};

pub const Candidate = struct {
    message: storage.Handle,
    header: packet.PayloadHeader,
    data: []const u8,
    fragment_index: u8,
    retry: bool,

    pub fn wireSize(self: Candidate) usize {
        return self.header.wireSize() + self.data.len;
    }
};

pub fn State(comptime config: channel.ChannelConfig, comptime payload_size: usize) type {
    const reliable = config.kind == .ReliableOrdered or config.kind == .ReliableUnordered;
    const window = if (reliable) config.reliable_buffer else 0;
    const Pool = storage.Pool(PendingMessage, @min(channel.messageLimit(config, payload_size), storage.inline_payload_limit));
    return struct {
        const Self = @This();
        pool: Pool = .{},
        queued: Pool.List = .{},
        next_unsent: ?usize = null,
        used: storage.QueueLimits = storage.empty,
        entries: [window]?InFlight = @splat(null),
        oldest_seq: u16 = 1,
        next_seq: u16 = 1,
        next_id: u16 = 1,
        prefer_retry: bool = false,

        pub fn capacity(self: *const Self, peer: storage.QueueLimits, total: storage.QueueLimits, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) storage.QueueLimits {
            const old_len = if (config.kind == .UnreliableLatest and self.queued.head != null)
                self.pool.data(self.pool.handle(self.queued.head.?)).?.len
            else
                0;
            const old_count: usize = if (config.kind == .UnreliableLatest and self.queued.head != null) 1 else 0;
            var result = config.send_limits.remaining(self.used).intersect(peer_limit.remaining(peer)).intersect(total_limit.remaining(total));
            result.max_bytes += old_len;
            result.max_messages += old_count;
            if (config.kind == .UnreliableLatest) result.max_messages = @min(result.max_messages, 1);
            return result;
        }

        pub fn admit(self: *Self, allocator: std.mem.Allocator, usage: storage.Usage, available: storage.QueueLimits, data: []const u8, fragmented: bool, count: u16) AdmissionError!void {
            if (!available.fits(data.len)) return error.WouldBlock;
            const value: PendingMessage = .{ .fragmented = fragmented, .count = count, .remaining_acks = count };
            if (config.kind == .UnreliableLatest) {
                if (self.queued.head) |index| {
                    const handle = self.pool.handle(index);
                    const previous_len = self.pool.data(handle).?.len;
                    try self.pool.replace(allocator, handle, data, value);
                    usage.release(previous_len);
                    usage.charge(data.len);
                    return;
                }
            }
            const max_messages = if (config.kind == .UnreliableLatest) 1 else config.send_limits.max_messages;
            try self.pool.init(allocator, max_messages);
            const handle = try self.pool.insert(allocator, data.len, value);
            @memcpy(self.pool.writableData(handle), data);
            self.pool.append(&self.queued, handle);
            if (self.next_unsent == null) self.next_unsent = handle.slot;
            usage.charge(data.len);
        }

        pub fn peekCandidate(self: *Self, channel_id: u8, now: u64, rto: u64) ?Candidate {
            if (comptime reliable) {
                if (self.prefer_retry) {
                    if (self.dueRetry(channel_id, now, rto)) |retry| return retry;
                }
            }
            if (self.next_unsent) |index| {
                const h = self.pool.handle(index);
                const message = self.pool.get(h).?;
                const head = self.pool.get(self.pool.handle(self.queued.head.?)).?;
                const barrier = (head.fragmented or message.fragmented) and self.queued.head.? != index;
                if (!reliable or (!barrier and self.next_seq -% self.oldest_seq < window)) {
                    return self.candidate(channel_id, h, @intCast(message.next_fragment), self.next_seq, false);
                }
            }
            if (comptime reliable) {
                if (!self.prefer_retry) return self.dueRetry(channel_id, now, rto);
            }
            return null;
        }

        fn dueRetry(self: *Self, channel_id: u8, now: u64, rto: u64) ?Candidate {
            var seq = self.oldest_seq;
            while (seq != self.next_seq) : (seq +%= 1) {
                const entry = self.entries[indexFor(seq)] orelse continue;
                if (now -| entry.sent_at >= rto) return self.candidate(channel_id, entry.message, entry.fragment_index, seq, true);
            }
            return null;
        }

        fn candidate(self: *Self, channel_id: u8, h: storage.Handle, index: u8, seq: u16, retry: bool) Candidate {
            const message = self.pool.get(h).?;
            var header: packet.PayloadHeader = .{ .channel_id = channel_id, .seq = if (config.kind == .Unreliable) 0 else seq };
            const payload = self.pool.data(h).?;
            var bytes = payload;
            if (config.frag_config) |cfg| {
                if (message.fragmented) {
                    const offset = @as(usize, index) * cfg.fragment_size;
                    bytes = payload[offset..@min(offset + cfg.fragment_size, payload.len)];
                    header.fragment = .{
                        .msg_id = message.wire_id orelse self.next_id,
                        .frag_count = @intCast(message.count),
                        .frag_index = index,
                        .total_size = @intCast(payload.len),
                    };
                }
            }
            return .{ .message = h, .header = header, .data = bytes, .fragment_index = index, .retry = retry };
        }

        pub fn commitSent(self: *Self, sent: Candidate, now: u64, allocator: std.mem.Allocator, usage: storage.Usage) void {
            if (comptime reliable) {
                const index = indexFor(sent.header.seq);
                self.prefer_retry = !sent.retry;
                if (sent.retry) {
                    self.entries[index].?.sent_at = now;
                    self.entries[index].?.retransmitted = true;
                    return;
                }
                self.entries[index] = .{
                    .message = sent.message,
                    .fragment_index = sent.fragment_index,
                    .seq = sent.header.seq,
                    .sent_at = now,
                };
            }
            self.next_seq +%= 1;
            const message = self.pool.get(sent.message).?;
            if (sent.header.fragment != null and message.wire_id == null) {
                message.wire_id = self.next_id;
                self.next_id +%= 1;
            }
            message.next_fragment += 1;
            if (message.next_fragment == message.count) {
                self.next_unsent = self.pool.next(sent.message.slot);
                if (!reliable) self.release(sent.message, allocator, usage);
            }
        }

        pub fn handleAck(self: *Self, seq: u16, now: u64, allocator: std.mem.Allocator, usage: storage.Usage) ?u64 {
            if (comptime !reliable) return null;
            const index = indexFor(seq);
            const entry = self.entries[index] orelse return null;
            if (entry.seq != seq) return null;
            self.entries[index] = null;
            while (self.oldest_seq != self.next_seq and self.entries[indexFor(self.oldest_seq)] == null) self.oldest_seq +%= 1;
            const message = self.pool.get(entry.message).?;
            message.remaining_acks -= 1;
            if (message.remaining_acks == 0) self.release(entry.message, allocator, usage);
            return if (entry.retransmitted) null else now -| entry.sent_at;
        }

        fn indexFor(seq: u16) usize {
            return @as(usize, seq) % window;
        }

        fn release(self: *Self, handle: storage.Handle, allocator: std.mem.Allocator, usage: storage.Usage) void {
            usage.release(self.pool.data(handle).?.len);
            self.pool.unlink(&self.queued, handle);
            self.pool.remove(allocator, handle);
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            self.pool.deinit(allocator);
            self.* = .{};
        }
    };
}
