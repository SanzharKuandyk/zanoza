const std = @import("std");
const storage = @import("../message_pool.zig");
const send_state = @import("../send_state.zig");
const scheduler = @import("scheduler.zig");
const TransportServerError = @import("error.zig").TransportServerError;
const root = @import("../root.zig");
const validation = @import("../validation/root.zig");
const packet_mod = @import("../packet.zig");
const server_mod = @import("../server/server.zig");
const channel_mod = @import("../channel.zig");
const state_mod = @import("../channel_state.zig");
const socket_mod = @import("socket.zig");
const RingQueue = @import("../ring_buffer.zig").RingQueue;
const UdpSocket = @import("udp.zig").UdpSocket;

pub fn TransportServer(comptime opts: root.Options, comptime SocketType: type) type {
    const Socket = if (SocketType == void) UdpSocket else SocketType;

    comptime {
        validation.options.validate(opts);
        if (SocketType != void) validation.socket.validate(Socket);
    }

    const Srv = server_mod.Server(opts);
    const max_packet_size = packet_mod.maxPacketSize(opts);
    const max_user_data = opts.max_payload_size;

    const peer_count = opts.max_clients;
    const Peer = struct {
        generation: ?u64 = null,
        send_used: root.QueueLimits = storage.empty,
        receive_used: root.QueueLimits = storage.empty,
        scheduling: scheduler.Peer = .{},
    };

    const States = state_mod.States(opts.channels, opts.max_payload_size, .lazy);
    const initial_states = state_mod.initStates(opts.channels, opts.max_payload_size, .lazy);

    return struct {
        const Self = @This();
        pub const Error = TransportServerError;
        /// Constructor errors include the selected socket implementation's open errors.
        pub const InitError = Error || socket_mod.OpenError(Socket);

        fn ChannelState(comptime channel_id: usize) type {
            return state_mod.ChannelState(opts.channels[channel_id], opts.max_payload_size, .lazy);
        }

        pub const max_message_size = max_user_data;

        pub const Event = union(enum) {
            ClientConnected: struct {
                cid: u64,
                addr: root.Address,
                user_data: ?[opts.user_data_size]u8,
            },
            ClientDisconnected: struct {
                cid: u64,
                addr: root.Address,
            },
        };

        pub const Message = struct {
            cid: u64,
            channel_id: u8,
            data: [max_user_data]u8,
            len: usize,
        };

        /// A view of a retained message, valid until consumption or disconnect.
        pub const MessageView = struct {
            cid: u64,
            channel_id: u8,
            payload: storage.Handle,
            generation: u64,
        };

        srv: Srv,
        socket: Socket,
        channel_states: *[opts.max_clients]States,
        rtt_state: *[opts.max_clients]channel_mod.RttState,
        allocator: std.mem.Allocator,
        peers: *[peer_count]Peer,
        total_send_used: root.QueueLimits = storage.empty,
        total_receive_used: root.QueueLimits = storage.empty,
        send_cursor: scheduler.Cursor = .{},
        ready_cursor: usize = 0,
        events: RingQueue(Event, opts.events_queue_size),
        messages: RingQueue(MessageView, opts.messages_queue_size),

        pub fn init(allocator: std.mem.Allocator, config: root.ServerConfig, bind_addr: root.Address) InitError!Self {
            const socket = try Socket.open(bind_addr);
            errdefer {
                var s = socket;
                s.close();
            }
            return initWithSocket(allocator, config, socket);
        }

        pub fn initWithSocket(allocator: std.mem.Allocator, config: root.ServerConfig, socket: Socket) TransportServerError!Self {
            const channel_states = try allocator.create([opts.max_clients]States);
            errdefer allocator.destroy(channel_states);
            for (channel_states) |*states| states.* = initial_states;

            const rtt_state = try allocator.create([opts.max_clients]channel_mod.RttState);
            errdefer allocator.destroy(rtt_state);
            rtt_state.* = @splat(.{});
            const peers = try allocator.create([peer_count]Peer);
            errdefer allocator.destroy(peers);
            for (peers) |*peer| peer.* = .{};
            const srv = try Srv.init(allocator, config);
            return .{
                .srv = srv,
                .socket = socket,
                .channel_states = channel_states,
                .rtt_state = rtt_state,
                .peers = peers,
                .allocator = allocator,
                .events = .{},
                .messages = .{},
            };
        }

        pub fn deinit(self: *Self) void {
            for (0..opts.max_clients) |slot| self.resetClientChannelState(slot);
            self.srv.deinit();
            self.socket.close();
            self.allocator.destroy(self.channel_states);
            self.allocator.destroy(self.rtt_state);
            self.allocator.destroy(self.peers);
        }

        pub fn tick(self: *Self) void {
            self.tickAt(std.Io.Timestamp.now(self.srv.io_threaded.io(), .awake));
        }

        pub const tickForTest = if (@import("builtin").is_test) tickAt else {};

        fn tickAt(self: *Self, timestamp: std.Io.Timestamp) void {
            self.srv.update(timestamp);
            const now = self.srv.getCurrentTime();
            var scratch: [max_packet_size]u8 = undefined;
            self.processEvents();
            self.flushOutgoing(&scratch);
            self.drainIncoming(now, &scratch);
            while (self.socket.recvfrom(&scratch)) |result| {
                self.srv.handlePacket(result.addr, scratch[0..result.len]) catch {};
                self.processEvents();
                self.flushOutgoing(&scratch);
                self.drainIncoming(now, &scratch);
            }
            for (self.srv.addr_to_slot.values()) |slot| self.drainOrdered(slot, now);
            self.publishReady();
            if (self.total_send_used.max_messages != 0) {
                scheduler.run(opts, self, &self.send_cursor, peer_count, now, &scratch);
            }
        }

        fn processEvents(self: *Self) void {
            while (self.srv.pollEvent()) |event| {
                switch (event) {
                    .ClientConnected => |e| {
                        const slot: usize = @intCast(e.cid);
                        self.syncPeer(slot);
                        _ = self.events.pushBack(.{ .ClientConnected = .{ .cid = e.cid, .addr = e.addr, .user_data = e.user_data } });
                    },
                    .ClientDisconnected => |e| {
                        self.syncPeer(@intCast(e.cid));
                        _ = self.events.pushBack(.{ .ClientDisconnected = .{ .cid = e.cid, .addr = e.addr } });
                    },
                }
            }
        }

        fn syncPeer(self: *Self, slot: usize) void {
            const generation = if (self.srv.clients[slot]) |conn| conn.sequence else null;
            if (self.peers[slot].generation == generation) return;
            self.resetClientChannelState(slot);
            self.peers[slot].generation = generation;
        }

        fn flushOutgoing(self: *Self, scratch: []u8) void {
            while (self.srv.peekOutgoing()) |out| {
                defer self.srv.consumeOutgoing();
                if (out.owner) |owner| {
                    const conn = self.srv.clients[owner.slot] orelse continue;
                    if (conn.sequence != owner.sequence) continue;
                }
                const len = packet_mod.serialize(opts, out.packet, scratch) catch continue;
                self.socket.sendto(out.addr, scratch[0..len]);
            }
        }

        fn drainIncoming(self: *Self, now: u64, scratch: []u8) void {
            while (self.srv.peekMessage()) |message| {
                const raw = message.*;
                self.srv.consumeMessage();
                defer self.srv.releasePayload(raw.payload);
                const slot = raw.slot;
                if (self.peers[slot].generation != raw.connection_sequence) continue;
                const data = self.srv.payloadData(raw.payload);
                inline for (opts.channels, 0..) |_, channel_id| {
                    if (raw.header.channel_id == channel_id) {
                        self.handleChannelIncoming(slot, channel_id, raw.header, data, now, scratch);
                    }
                }
            }
        }

        fn handleChannelIncoming(self: *Self, slot: usize, comptime channel_id: usize, header: packet_mod.PayloadHeader, data: []const u8, now: u64, scratch: []u8) void {
            const state = &self.channel_states[slot][channel_id];
            if (header.is_ack) {
                if (self.sendState(slot, channel_id)) |send| {
                    if (send.handleAck(header.seq, now, self.allocator, self.sendUsage(slot, channel_id))) |sample| {
                        self.rtt_state[slot].update(sample);
                    }
                }
                return;
            }
            if (state.recv.accept(header, data, now, self.allocator, self.receiveUsage(slot, channel_id), opts.peer_receive_limits, opts.total_receive_limits)) {
                const ack: packet_mod.PayloadHeader = .{ .channel_id = header.channel_id, .seq = header.seq, .is_ack = true };
                const wire = packet_mod.serializePayload(opts, ack, &.{}, scratch) catch unreachable;
                self.socket.sendto(self.srv.clients[slot].?.addr, wire);
            }
        }

        fn drainOrdered(self: *Self, slot: usize, now: u64) void {
            inline for (opts.channels, 0..) |_, channel_id| {
                self.channel_states[slot][channel_id].recv.drainOrdered(now, self.allocator, self.receiveUsage(slot, channel_id), opts.peer_receive_limits, opts.total_receive_limits);
            }
        }

        pub fn sendOnChannel(self: *Self, cid: u64, channel_id: u8, data: []const u8) TransportServerError!void {
            const slot = try self.srv.getClientSlot(cid);
            self.syncPeer(slot);
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) return self.admit(slot, index, data);
            }
            return error.InvalidChannel;
        }

        /// Effective pending capacity, including replacement credit for UnreliableLatest.
        pub fn sendCapacity(self: *const Self, cid: u64, channel_id: u8) TransportServerError!root.QueueLimits {
            const slot = try self.srv.getClientSlot(cid);
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) return self.capacity(slot, index);
            }
            return error.InvalidChannel;
        }

        fn admit(self: *Self, slot: usize, comptime channel_id: usize, data: []const u8) TransportServerError!void {
            const config = opts.channels[channel_id];
            if (data.len > channel_mod.messageLimit(config, opts.max_payload_size)) return error.MessageTooLarge;
            const available = self.capacity(slot, channel_id);
            if (!available.fits(data.len)) return error.WouldBlock;
            var fragmented = false;
            var count: u16 = 1;
            if (config.frag_config) |cfg| {
                fragmented = cfg.policy == .always or data.len > opts.max_payload_size;
                if (fragmented and data.len > 0) count = @intCast((data.len - 1) / cfg.fragment_size + 1);
            }
            const field = &self.channel_states[slot][channel_id].send;
            if (field.* == null) {
                const send = try self.allocator.create(ChannelState(channel_id).Send);
                errdefer self.allocator.destroy(send);
                send.* = .{};
                const usage: storage.Usage = .{ .channel = &send.used, .peer = &self.peers[slot].send_used, .total = &self.total_send_used };
                try send.admit(self.allocator, usage, available, data, fragmented, count);
                field.* = send;
                return;
            }
            const send = self.sendState(slot, channel_id).?;
            try send.admit(self.allocator, self.sendUsage(slot, channel_id), available, data, fragmented, count);
        }

        fn capacity(self: *const Self, slot: usize, comptime channel_id: usize) root.QueueLimits {
            const peer_used = self.peers[slot].send_used;
            const send = self.channel_states[slot][channel_id].send;
            if (send) |current| return current.capacity(peer_used, self.total_send_used, opts.peer_send_limits, opts.total_send_limits);
            return opts.channels[channel_id].send_limits.intersect(opts.peer_send_limits.remaining(peer_used)).intersect(opts.total_send_limits.remaining(self.total_send_used));
        }

        fn sendState(self: *Self, slot: usize, comptime channel_id: usize) ?*ChannelState(channel_id).Send {
            return self.channel_states[slot][channel_id].send;
        }

        fn sendUsage(self: *Self, slot: usize, comptime channel_id: usize) storage.Usage {
            return .{ .channel = &self.sendState(slot, channel_id).?.used, .peer = &self.peers[slot].send_used, .total = &self.total_send_used };
        }

        fn receiveUsage(self: *Self, slot: usize, comptime channel_id: usize) storage.Usage {
            return .{ .channel = &self.channel_states[slot][channel_id].recv.used, .peer = &self.peers[slot].receive_used, .total = &self.total_receive_used };
        }

        pub fn schedulingPeer(self: *Self, slot: usize) ?*scheduler.Peer {
            if (self.peers[slot].generation == null) return null;
            return &self.peers[slot].scheduling;
        }

        pub fn schedulingChannel(self: *Self, slot: usize, index: usize) *scheduler.Channel {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) return &self.channel_states[slot][channel_id].scheduling;
            }
            unreachable;
        }

        pub fn peekTransmission(self: *Self, slot: usize, index: usize, now: u64) ?send_state.Candidate {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) {
                    const send = self.sendState(slot, channel_id) orelse return null;
                    return send.peekCandidate(@intCast(channel_id), now, self.rtt_state[slot].rto(opts.reliable_resend_ns));
                }
            }
            unreachable;
        }

        pub fn transmit(self: *Self, slot: usize, index: usize, candidate: send_state.Candidate, now: u64, scratch: []u8) void {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) {
                    self.socket.sendto(self.srv.clients[slot].?.addr, scheduler.writeData(opts, candidate, scratch));
                    self.srv.clients[slot].?.last_send = now;
                    self.sendState(slot, channel_id).?.commitSent(candidate, now, self.allocator, self.sendUsage(slot, channel_id));
                    return;
                }
            }
            unreachable;
        }

        pub fn pollEvent(self: *Self) ?Event {
            // Copy-out convenience API.
            return self.events.popFront();
        }

        pub fn pollMessage(self: *Self) ?Message {
            // Copy-out convenience API built on top of the zero-copy message view.
            // Note: assembled (fragmented) messages are truncated to max_user_data bytes.
            // Use peekMessage/messageData/consumeMessage for full access to large messages.
            const msg = self.peekMessage() orelse return null;
            const data = self.messageData(msg);
            const copy_len = @min(data.len, max_user_data);
            var owned: Message = .{
                .cid = msg.cid,
                .channel_id = msg.channel_id,
                .data = undefined,
                .len = copy_len,
            };
            @memcpy(owned.data[0..copy_len], data[0..copy_len]);
            self.consumeMessage();
            return owned;
        }

        pub fn peekMessage(self: *const Self) ?*const MessageView {
            // Zero-copy view into the front message. Read bytes with messageData(msg).
            return self.messages.peekFront();
        }

        pub fn messageData(self: *const Self, msg: *const MessageView) []const u8 {
            const slot: usize = @intCast(msg.cid);
            if (self.peers[slot].generation != msg.generation) return &.{};
            inline for (opts.channels, 0..) |_, channel_id| {
                if (msg.channel_id == channel_id) return self.channel_states[slot][channel_id].recv.pool.data(msg.payload) orelse &.{};
            }
            unreachable;
        }

        pub fn consumeMessage(self: *Self) void {
            const msg = self.messages.popFront() orelse return;
            const slot: usize = @intCast(msg.cid);
            inline for (opts.channels, 0..) |_, channel_id| {
                if (msg.channel_id == channel_id) {
                    self.channel_states[slot][channel_id].recv.release(msg.payload, self.allocator, self.receiveUsage(slot, channel_id));
                }
            }
            self.publishReady();
        }

        fn publishReady(self: *Self) void {
            if (self.total_receive_used.max_messages == 0) return;
            const count = peer_count * opts.channels.len;
            var missed: usize = 0;
            while (missed < count and !self.messages.isFull()) {
                const index = self.ready_cursor % count;
                self.ready_cursor = index + 1;
                const slot = index / opts.channels.len;
                const generation = self.peers[slot].generation orelse {
                    missed += 1;
                    continue;
                };
                var published = false;
                inline for (opts.channels, 0..) |_, channel_id| {
                    if (index % opts.channels.len == channel_id) {
                        if (self.channel_states[slot][channel_id].recv.takeReady()) |handle| {
                            _ = self.messages.pushBack(.{
                                .cid = @intCast(slot),
                                .channel_id = @intCast(channel_id),
                                .payload = handle,
                                .generation = generation,
                            });
                            published = true;
                        }
                    }
                }
                missed = if (published) 0 else missed + 1;
            }
        }

        pub fn getStateMachine(self: *Self) *Srv {
            return &self.srv;
        }

        fn resetClientChannelState(self: *Self, slot: usize) void {
            const count = self.messages.count();
            for (0..count) |_| {
                const msg = self.messages.popFront().?;
                if (msg.cid != slot) _ = self.messages.pushBack(msg);
            }
            if (self.send_cursor.index % peer_count == slot) self.send_cursor.continuing = false;
            self.total_send_used = self.total_send_used.remaining(self.peers[slot].send_used);
            self.total_receive_used = self.total_receive_used.remaining(self.peers[slot].receive_used);
            self.peers[slot] = .{};
            inline for (opts.channels, 0..) |_, index| self.channel_states[slot][index].deinit(self.allocator);
            self.rtt_state[slot] = .{};
        }
    };
}
