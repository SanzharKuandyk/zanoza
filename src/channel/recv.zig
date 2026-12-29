const std = @import("std");
const packet = @import("../packet.zig");
const ChannelConfig = @import("config.zig").ChannelConfig;

/// Sequence comparison with 16-bit wrapping (half-space rule).
/// Returns true if `a` is strictly after `b` in sequence space.
pub fn seqGreater(a: u16, b: u16) bool {
    return a != b and (a -% b) < 0x8000;
}

/// Per-channel receive state: ordering/dedup plus optional fragment reassembly.
/// Holds only `Ref` handles into the pool — zero extra copies on ordinary and
/// out-of-order packets.
pub fn RecvState(comptime config: ChannelConfig, comptime Ref: type) type {
    const reliable = config.kind == .ReliableOrdered or config.kind == .ReliableUnordered;
    const frag_slots = if (config.fragment) |cfg| cfg.assembly_slots else 0;
    const recv_window = config.recv_window;

    const Future = struct {
        seq: u16,
        ref: Ref,
        fragment: ?packet.FragmentHeader,
    };

    const Assembly = struct {
        msg_id: u16,
        ref: Ref,
        frag_count: u8,
        received: u8 = 0,
        mask: [32]u8 = @splat(0),
        started_at: u64,

        fn hasFrag(self: *const @This(), fi: u8) bool {
            const bit: u3 = @intCast(fi % 8);
            return (self.mask[fi / 8] >> bit) & 1 != 0;
        }

        fn markFrag(self: *@This(), fi: u8) void {
            const bit: u3 = @intCast(fi % 8);
            self.mask[fi / 8] |= @as(u8, 1) << bit;
        }
    };

    const Order = switch (config.kind) {
        .Unreliable => void,
        .UnreliableLatest => struct {
            last_seq: u16 = 0,
            initialized: bool = false,
        },
        .ReliableOrdered => struct {
            next_seq: u16 = 1,
            futures: [recv_window]?Future = @splat(null),
        },
        .ReliableUnordered => struct {
            initialized: bool = false,
            newest_seq: u16 = 0,
            seen: [recv_window]?u16 = @splat(null),
        },
    };

    return struct {
        const Self = @This();

        pub const Result = struct {
            ack: bool = false,
            deliver: ?Ref = null,
        };

        const AssembleStatus = union(enum) {
            rejected,
            pending,
            complete: Ref,
        };

        order: Order = if (config.kind == .Unreliable) {} else .{},
        assemblies: [frag_slots]?Assembly = @splat(null),

        /// Consume an incoming packet `ref` from `pool`.
        /// Ownership of `ref` transfers into `RecvState`: it is either returned in
        /// `Result.deliver`, retained in `futures`, merged into an assembly and freed,
        /// or freed immediately when dropped/duplicate.
        pub fn receive(
            self: *Self,
            hdr: packet.PayloadHeader,
            ref: Ref,
            pool: anytype,
            allocator: std.mem.Allocator,
            now_ns: u64,
        ) Result {
            switch (comptime config.kind) {
                .Unreliable => {
                    if (hdr.fragment) |frag| {
                        return switch (self.assemble(frag, ref, pool, allocator, now_ns)) {
                            .complete => |msg_ref| .{ .deliver = msg_ref },
                            else => .{},
                        };
                    }
                    return .{ .deliver = ref };
                },
                .UnreliableLatest => {
                    if (self.order.initialized and !seqGreater(hdr.seq, self.order.last_seq)) {
                        pool.free(allocator, ref);
                        return .{};
                    }
                    self.order.initialized = true;
                    self.order.last_seq = hdr.seq;
                    return .{ .deliver = ref };
                },
                .ReliableUnordered => {
                    if (self.order.initialized) {
                        if (!seqGreater(hdr.seq, self.order.newest_seq) and self.order.newest_seq -% hdr.seq >= recv_window) {
                            pool.free(allocator, ref);
                            return .{};
                        }
                        if (self.order.seen[@as(usize, hdr.seq) % recv_window] == hdr.seq) {
                            pool.free(allocator, ref);
                            return .{ .ack = true };
                        }
                    }

                    if (hdr.fragment) |frag| {
                        switch (self.assemble(frag, ref, pool, allocator, now_ns)) {
                            .rejected => return .{},
                            .pending => {
                                self.markUnorderedSeen(hdr.seq);
                                return .{ .ack = true };
                            },
                            .complete => |msg_ref| {
                                self.markUnorderedSeen(hdr.seq);
                                return .{ .ack = true, .deliver = msg_ref };
                            },
                        }
                    }

                    self.markUnorderedSeen(hdr.seq);
                    return .{ .ack = true, .deliver = ref };
                },
                .ReliableOrdered => {
                    if (hdr.seq == self.order.next_seq) {
                        self.order.next_seq +%= 1;
                        if (hdr.fragment) |frag| {
                            return .{
                                .ack = true,
                                .deliver = switch (self.assemble(frag, ref, pool, allocator, now_ns)) {
                                    .complete => |msg_ref| msg_ref,
                                    else => null,
                                },
                            };
                        }
                        return .{ .ack = true, .deliver = ref };
                    }

                    // Already delivered earlier -> duplicate ACK.
                    if (!seqGreater(hdr.seq, self.order.next_seq)) {
                        pool.free(allocator, ref);
                        return .{ .ack = true };
                    }

                    if (comptime recv_window == 0) {
                        pool.free(allocator, ref);
                        return .{};
                    }

                    const ahead = hdr.seq -% self.order.next_seq;
                    if (ahead > recv_window) {
                        pool.free(allocator, ref);
                        return .{};
                    }

                    const idx = @as(usize, hdr.seq) % recv_window;
                    if (self.order.futures[idx]) |existing| {
                        pool.free(allocator, ref);
                        return .{ .ack = existing.seq == hdr.seq };
                    }

                    // Keep at least one pool slot free so the missing gap packet / ACKs can arrive.
                    if (pool.free_count == 0) {
                        pool.free(allocator, ref);
                        return .{};
                    }

                    self.order.futures[idx] = .{ .seq = hdr.seq, .ref = ref, .fragment = hdr.fragment };
                    return .{ .ack = true };
                },
            }
        }

        /// Drain the next contiguous ready message released from the ordered future window.
        /// Returns a `Ref` directly (zero copy for non-fragmented packets).
        pub fn takeReady(self: *Self, pool: anytype, allocator: std.mem.Allocator, now_ns: u64) ?Ref {
            if (comptime config.kind != .ReliableOrdered or recv_window == 0) return null;

            while (true) {
                const idx = @as(usize, self.order.next_seq) % recv_window;
                const entry = self.order.futures[idx] orelse return null;
                if (entry.seq != self.order.next_seq) return null;

                self.order.futures[idx] = null;
                self.order.next_seq +%= 1;

                if (entry.fragment) |frag| {
                    switch (self.assemble(frag, entry.ref, pool, allocator, now_ns)) {
                        .complete => |msg_ref| return msg_ref,
                        else => continue,
                    }
                }
                return entry.ref;
            }
        }

        fn markUnorderedSeen(self: *Self, seq: u16) void {
            self.order.seen[@as(usize, seq) % recv_window] = seq;
            if (!self.order.initialized or seqGreater(seq, self.order.newest_seq)) {
                self.order.newest_seq = seq;
            }
            self.order.initialized = true;
        }

        /// Merges `frag_ref` into the matching assembly slot and always frees `frag_ref`.
        fn assemble(
            self: *Self,
            frag: packet.FragmentHeader,
            frag_ref: Ref,
            pool: anytype,
            allocator: std.mem.Allocator,
            now_ns: u64,
        ) AssembleStatus {
            defer pool.free(allocator, frag_ref);

            if (comptime config.fragment == null) return .rejected;
            const cfg = comptime config.fragment.?;

            var free_slot: ?*?Assembly = null;
            var oldest_slot: ?*?Assembly = null;
            const target = for (&self.assemblies) |*slot| {
                if (slot.*) |ab| {
                    if (ab.msg_id == frag.msg_id) break slot;
                    if (oldest_slot == null or ab.started_at < oldest_slot.?.*.?.started_at) oldest_slot = slot;
                } else if (free_slot == null) {
                    free_slot = slot;
                }
            } else free_slot orelse blk: {
                if (comptime reliable) return .rejected;
                const victim = oldest_slot orelse return .rejected;
                pool.free(allocator, victim.*.?.ref);
                victim.* = null;
                break :blk victim;
            };

            if (target.* == null) {
                // Keep at least one slot free after `frag_ref` is released.
                if (pool.free_count == 0) return .rejected;
                const msg_ref = pool.alloc(allocator, frag.total_size) catch return .rejected;
                target.* = .{
                    .msg_id = frag.msg_id,
                    .ref = msg_ref,
                    .frag_count = frag.frag_count,
                    .started_at = now_ns,
                };
            }

            const ab = &target.*.?;
            const assembled_buf = pool.writable(ab.ref);
            if (frag.frag_count != ab.frag_count or frag.total_size != assembled_buf.len) return .rejected;
            if (ab.hasFrag(frag.frag_index)) return .pending;

            ab.markFrag(frag.frag_index);
            ab.received += 1;

            const chunk = pool.slice(frag_ref);
            const offset = @as(usize, frag.frag_index) * cfg.fragment_size;
            if (offset < assembled_buf.len) {
                const copy_len = @min(chunk.len, assembled_buf.len - offset);
                @memcpy(assembled_buf[offset .. offset + copy_len], chunk[0..copy_len]);
            }

            if (ab.received == ab.frag_count) {
                const done_ref = ab.ref;
                target.* = null;
                return .{ .complete = done_ref };
            }
            return .pending;
        }

        pub fn deinit(self: *Self, pool: anytype, allocator: std.mem.Allocator) void {
            if (comptime config.kind == .ReliableOrdered) {
                for (&self.order.futures) |*slot| {
                    if (slot.*) |entry| pool.free(allocator, entry.ref);
                    slot.* = null;
                }
            }
            for (&self.assemblies) |*slot| {
                if (slot.*) |ab| pool.free(allocator, ab.ref);
                slot.* = null;
            }
            self.* = .{};
        }
    };
}

test "RecvState scan lookup avoids modulo collision and preserves reliable assemblies" {
    const testing = std.testing;
    const Pool = @import("../payload_pool.zig").PayloadPool(16, 16);

    // 1. Unreliable with 3 slots: msg_id 1 and 4 share (id % 3 == 1) yet must not collide.
    const UnrelCfg: ChannelConfig = .{
        .kind = .Unreliable,
        .fragment = .{ .policy = .always, .fragment_size = 4, .assembly_slots = 3 },
    };
    var pool = Pool.init();
    defer pool.deinit(testing.allocator);
    var unrel: RecvState(UnrelCfg, Pool.Ref) = .{};
    defer unrel.deinit(&pool, testing.allocator);

    const f1_0: packet.PayloadHeader = .{ .channel_id = 0, .fragment = .{ .msg_id = 1, .frag_count = 2, .frag_index = 0, .total_size = 8 } };
    const f4_0: packet.PayloadHeader = .{ .channel_id = 0, .fragment = .{ .msg_id = 4, .frag_count = 2, .frag_index = 0, .total_size = 8 } };
    const f1_1: packet.PayloadHeader = .{ .channel_id = 0, .fragment = .{ .msg_id = 1, .frag_count = 2, .frag_index = 1, .total_size = 8 } };
    const f4_1: packet.PayloadHeader = .{ .channel_id = 0, .fragment = .{ .msg_id = 4, .frag_count = 2, .frag_index = 1, .total_size = 8 } };

    try testing.expect(unrel.receive(f1_0, pool.allocCopy("AAAA").?, &pool, testing.allocator, 10).deliver == null);
    try testing.expect(unrel.receive(f4_0, pool.allocCopy("BBBB").?, &pool, testing.allocator, 20).deliver == null);

    const d1 = unrel.receive(f1_1, pool.allocCopy("aaaa").?, &pool, testing.allocator, 30).deliver.?;
    try testing.expectEqualStrings("AAAAaaaa", pool.slice(d1));
    pool.free(testing.allocator, d1);

    const d4 = unrel.receive(f4_1, pool.allocCopy("bbbb").?, &pool, testing.allocator, 40).deliver.?;
    try testing.expectEqualStrings("BBBBbbbb", pool.slice(d4));
    pool.free(testing.allocator, d4);
    try testing.expectEqual(@as(usize, 16), pool.free_count);

    // 2. ReliableUnordered with 1 slot: a second concurrent message is rejected without ACK
    // instead of evicting the active reliable assembly.
    const RelCfg: ChannelConfig = .{
        .kind = .ReliableUnordered,
        .recv_window = 8,
        .fragment = .{ .policy = .always, .fragment_size = 4, .assembly_slots = 1 },
    };
    var rel: RecvState(RelCfg, Pool.Ref) = .{};
    defer rel.deinit(&pool, testing.allocator);

    const r1_0: packet.PayloadHeader = .{ .channel_id = 0, .seq = 1, .fragment = .{ .msg_id = 1, .frag_count = 2, .frag_index = 0, .total_size = 8 } };
    const r2_0: packet.PayloadHeader = .{ .channel_id = 0, .seq = 2, .fragment = .{ .msg_id = 2, .frag_count = 2, .frag_index = 0, .total_size = 8 } };
    const r1_1: packet.PayloadHeader = .{ .channel_id = 0, .seq = 3, .fragment = .{ .msg_id = 1, .frag_count = 2, .frag_index = 1, .total_size = 8 } };

    try testing.expect(rel.receive(r1_0, pool.allocCopy("XXXX").?, &pool, testing.allocator, 10).ack);
    const rejected = rel.receive(r2_0, pool.allocCopy("YYYY").?, &pool, testing.allocator, 20);
    try testing.expect(!rejected.ack);
    try testing.expect(rejected.deliver == null);

    const done = rel.receive(r1_1, pool.allocCopy("xxxx").?, &pool, testing.allocator, 30);
    try testing.expect(done.ack);
    try testing.expectEqualStrings("XXXXxxxx", pool.slice(done.deliver.?));
    pool.free(testing.allocator, done.deliver.?);

    // Once the slot is free, retransmitting seq=2 succeeds and ACKs.
    try testing.expect(rel.receive(r2_0, pool.allocCopy("YYYY").?, &pool, testing.allocator, 40).ack);
}
