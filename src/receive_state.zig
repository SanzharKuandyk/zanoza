const std = @import("std");
const packet = @import("packet.zig");
const channel = @import("channel.zig");
const storage = @import("message_pool.zig");

const Assembly = struct {
    id: u16,
    count: u8,
    received: u8 = 0,
    seen: [32]u8 = @splat(0),
    handle: storage.Handle,
    started_at: u64,

    fn accept(self: *Assembly, index: u8) bool {
        const bit = @as(u8, 1) << @as(u3, @intCast(index % 8));
        const byte = &self.seen[index / 8];
        if (byte.* & bit != 0) return false;
        byte.* |= bit;
        self.received += 1;
        return true;
    }
};

pub fn State(comptime config: channel.ChannelConfig, comptime payload_size: usize) type {
    const Pool = storage.Pool(void, @min(channel.messageLimit(config, payload_size), storage.inline_payload_limit));
    const slot_count = if (config.frag_config) |frag| frag.frag_assembly_slots else 0;
    const reliable = config.kind == .ReliableOrdered or config.kind == .ReliableUnordered;
    return struct {
        const Self = @This();
        const Ordered = channel.ReliableOrderedRecvState(config.ordered_recv_window, payload_size);
        const Unordered = channel.ReliableUnorderedRecvState(config.unordered_recv_window);

        ordered: if (config.kind == .ReliableOrdered) Ordered else void = if (config.kind == .ReliableOrdered) .{} else {},
        unordered: if (config.kind == .ReliableUnordered) Unordered else void = if (config.kind == .ReliableUnordered) .{} else {},
        latest: if (config.kind == .UnreliableLatest) channel.UnreliableLatestState else void = if (config.kind == .UnreliableLatest) .{} else {},
        assemblies: [slot_count]?Assembly = @splat(null),
        pool: Pool = .{},
        ready: Pool.List = .{},
        used: storage.QueueLimits = storage.empty,

        pub fn accept(self: *Self, header: packet.PayloadHeader, bytes: []const u8, now: u64, allocator: std.mem.Allocator, usage: storage.Usage, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) bool {
            const size = if (header.fragment) |frag| @as(usize, frag.total_size) else bytes.len;
            if (size > channel.messageLimit(config, payload_size)) return false;

            switch (config.kind) {
                .ReliableOrdered => {
                    if (header.seq != self.ordered.next_seq) {
                        const action = self.ordered.receiveFragment(allocator, header.seq, bytes, header.fragment) catch return false;
                        return action == .ack_only;
                    }
                    // This sequence may already be retained in the future window.
                    if (self.ordered.peekReady() != null) return true;
                    if (!self.store(header.fragment, bytes, now, allocator, usage, peer_limit, total_limit)) return false;
                    self.ordered.next_seq +%= 1;
                    self.drainOrdered(now, allocator, usage, peer_limit, total_limit);
                    return true;
                },
                .ReliableUnordered => {
                    switch (self.unordered.inspect(header.seq)) {
                        .duplicate => return true,
                        .stale => return false,
                        .deliver => {},
                    }
                    if (!self.store(header.fragment, bytes, now, allocator, usage, peer_limit, total_limit)) return false;
                    _ = self.unordered.classify(header.seq);
                    return true;
                },
                .UnreliableLatest => {
                    if (self.latest.accept(header.seq)) _ = self.store(null, bytes, now, allocator, usage, peer_limit, total_limit);
                },
                .Unreliable => {
                    _ = self.store(header.fragment, bytes, now, allocator, usage, peer_limit, total_limit);
                },
            }
            return false;
        }

        pub fn drainOrdered(self: *Self, now: u64, allocator: std.mem.Allocator, usage: storage.Usage, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) void {
            if (comptime config.kind != .ReliableOrdered) return;
            while (self.ordered.peekReady()) |bytes| {
                if (!self.store(self.ordered.readyFragment(), bytes, now, allocator, usage, peer_limit, total_limit)) break;
                self.ordered.consumeReady();
            }
        }

        fn store(self: *Self, fragment: ?packet.FragmentHeader, bytes: []const u8, now: u64, allocator: std.mem.Allocator, usage: storage.Usage, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) bool {
            if (fragment) |frag| {
                if (comptime config.frag_config) |cfg| {
                    const slot = self.findAssembly(frag, now, allocator, usage, peer_limit, total_limit) orelse return false;
                    const assembly = &slot.*.?;
                    const message = self.pool.writableData(assembly.handle);
                    if (assembly.count != frag.frag_count or message.len != frag.total_size) return false;
                    if (assembly.accept(frag.frag_index)) {
                        const offset = @as(usize, frag.frag_index) * cfg.fragment_size;
                        @memcpy(message[offset..][0..bytes.len], bytes);
                    }
                    if (assembly.received == assembly.count) {
                        self.pool.append(&self.ready, assembly.handle);
                        slot.* = null;
                    }
                    return true;
                }
                return false;
            }
            const handle = self.reserve(bytes.len, allocator, usage, peer_limit, total_limit) orelse return false;
            @memcpy(self.pool.writableData(handle), bytes);
            self.pool.append(&self.ready, handle);
            return true;
        }

        fn findAssembly(self: *Self, frag: packet.FragmentHeader, now: u64, allocator: std.mem.Allocator, usage: storage.Usage, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) ?*?Assembly {
            var free: ?*?Assembly = null;
            var oldest: ?*?Assembly = null;
            for (&self.assemblies) |*slot| {
                if (slot.*) |assembly| {
                    if (assembly.id == frag.msg_id) return slot;
                    if (oldest == null or assembly.started_at < oldest.?.*.?.started_at) oldest = slot;
                } else {
                    free = slot;
                }
            }
            const slot = free orelse blk: {
                if (reliable) return null;
                const evicted = oldest orelse return null;
                self.release(evicted.*.?.handle, allocator, usage);
                evicted.* = null;
                break :blk evicted;
            };
            const handle = self.reserve(frag.total_size, allocator, usage, peer_limit, total_limit) orelse return null;
            slot.* = .{ .id = frag.msg_id, .count = frag.frag_count, .handle = handle, .started_at = now };
            return slot;
        }

        fn reserve(self: *Self, size: usize, allocator: std.mem.Allocator, usage: storage.Usage, peer_limit: storage.QueueLimits, total_limit: storage.QueueLimits) ?storage.Handle {
            const capacity = config.receive_limits.remaining(self.used).intersect(peer_limit.remaining(usage.peer.*)).intersect(total_limit.remaining(usage.total.*));
            if (!capacity.fits(size)) return null;
            self.pool.init(allocator, config.receive_limits.max_messages) catch return null;
            const handle = self.pool.insert(allocator, size, {}) catch return null;
            usage.charge(size);
            return handle;
        }

        pub fn takeReady(self: *Self) ?storage.Handle {
            const handle = self.pool.handle(self.ready.head orelse return null);
            self.pool.unlink(&self.ready, handle);
            return handle;
        }

        pub fn release(self: *Self, handle: storage.Handle, allocator: std.mem.Allocator, usage: storage.Usage) void {
            usage.release(self.pool.data(handle).?.len);
            self.pool.remove(allocator, handle);
        }

        pub fn deinit(self: *Self, allocator: std.mem.Allocator) void {
            if (config.kind == .ReliableOrdered) self.ordered.deinit(allocator);
            self.pool.deinit(allocator);
            self.* = .{};
        }
    };
}
