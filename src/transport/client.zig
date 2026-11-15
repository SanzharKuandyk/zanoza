const std = @import("std");
const storage = @import("../message_pool.zig");
const send_state = @import("../send_state.zig");
const scheduler = @import("scheduler.zig");
const TransportClientError = @import("error.zig").TransportClientError;
const root = @import("../root.zig");
const validation = @import("../validation/root.zig");
const packet_mod = @import("../packet.zig");
const client_mod = @import("../client/client.zig");
const channel_mod = @import("../channel.zig");
const state_mod = @import("../channel_state.zig");
const socket_mod = @import("socket.zig");
const RingQueue = @import("../ring_buffer.zig").RingQueue;
const AddressKey = @import("../addr.zig").AddressKey;
const UdpSocket = @import("udp.zig").UdpSocket;

pub fn TransportClient(comptime opts: root.Options, comptime SocketType: type) type {
    const Socket = if (SocketType == void) UdpSocket else SocketType;

    comptime {
        validation.options.validate(opts);
        if (SocketType != void) validation.socket.validate(Socket);
    }

    const Cli = client_mod.Client(opts);
    const max_packet_size = packet_mod.maxPacketSize(opts);
    const max_payload_size = opts.max_payload_size;

    const peer_count = 1;
    const Peer = struct {
        generation: ?u64 = null,
        send_used: root.QueueLimits = storage.empty,
        receive_used: root.QueueLimits = storage.empty,
        scheduling: scheduler.Peer = .{},
    };

    const States = state_mod.States(opts.channels, opts.max_payload_size, .embedded);
    const initial_states = state_mod.initStates(opts.channels, opts.max_payload_size, .embedded);

    const ConnectTokenType = if (opts.ConnectToken == void)
        @import("../handshake.zig").DefaultConnectToken(opts.user_data_size, opts.max_token_addresses)
    else
        opts.ConnectToken;

    return struct {
        const Self = @This();
        pub const Error = TransportClientError;
        /// Constructor errors include the selected socket implementation's open errors.
        pub const InitError = Error || socket_mod.OpenError(Socket);

        fn ChannelState(comptime channel_id: usize) type {
            return state_mod.ChannelState(opts.channels[channel_id], opts.max_payload_size, .embedded);
        }

        pub const max_message_size = max_payload_size;
        pub const Event = enum { Connected, Disconnected };

        pub const Message = struct {
            channel_id: u8,
            data: [max_payload_size]u8,
            len: usize,
        };

        /// A view of a retained message, valid until consumption or disconnect.
        pub const MessageView = struct {
            channel_id: u8,
            payload: storage.Handle,
            generation: u64,
        };

        cli: Cli,
        socket: Socket,
        allocator: std.mem.Allocator,
        peer: Peer = .{},
        total_send_used: root.QueueLimits = storage.empty,
        total_receive_used: root.QueueLimits = storage.empty,
        send_cursor: scheduler.Cursor = .{},
        ready_cursor: usize = 0,
        channel_states: States,
        rtt_state: channel_mod.RttState,
        events: RingQueue(Event, opts.events_queue_size),
        messages: RingQueue(MessageView, opts.messages_queue_size),

        pub fn init(config: root.ClientConfig, bind_addr: root.Address) InitError!Self {
            return initWithAllocator(std.heap.page_allocator, config, bind_addr);
        }

        pub fn initWithAllocator(allocator: std.mem.Allocator, config: root.ClientConfig, bind_addr: root.Address) InitError!Self {
            const socket = try Socket.open(bind_addr);
            errdefer {
                var s = socket;
                s.close();
            }
            return initWithSocketAndAllocator(allocator, config, socket);
        }

        pub fn initWithSocket(config: root.ClientConfig, socket: Socket) TransportClientError!Self {
            return initWithSocketAndAllocator(std.heap.page_allocator, config, socket);
        }

        pub fn initWithSocketAndAllocator(allocator: std.mem.Allocator, config: root.ClientConfig, socket: Socket) TransportClientError!Self {
            const cli = try Cli.initWithAllocator(allocator, config);
            return .{
                .cli = cli,
                .socket = socket,
                .allocator = allocator,
                .channel_states = initial_states,
                .rtt_state = .{},
                .events = .{},
                .messages = .{},
            };
        }

        pub fn deinit(self: *Self) void {
            self.resetChannelState();
            self.socket.close();
            self.cli.deinit();
        }

        pub fn tick(self: *Self) void {
            self.tickAt(std.Io.Timestamp.now(self.cli.io_threaded.io(), .awake));
        }

        pub const tickForTest = if (@import("builtin").is_test) tickAt else {};

        fn tickAt(self: *Self, timestamp: std.Io.Timestamp) void {
            self.cli.update(timestamp);
            const now = self.cli.getCurrentTime();
            var scratch: [max_packet_size]u8 = undefined;
            self.processEvents();
            self.flushOutgoing(&scratch);
            self.drainIncoming(now, &scratch);
            while (self.socket.recvfrom(&scratch)) |result| {
                if (!AddressKey.eql(AddressKey.fromAddress(result.addr), AddressKey.fromAddress(self.cli.config.server_addr))) continue;
                self.cli.handlePacket(scratch[0..result.len]) catch {};
                self.processEvents();
                self.flushOutgoing(&scratch);
                self.drainIncoming(now, &scratch);
            }
            if (self.peer.generation != null) self.drainOrdered(now);
            self.publishReady();
            if (self.total_send_used.max_messages != 0) {
                scheduler.run(opts, self, &self.send_cursor, peer_count, now, &scratch);
            }
        }

        fn processEvents(self: *Self) void {
            self.syncPeer();
            while (self.cli.pollEvent()) |event| {
                _ = self.events.pushBack(switch (event) {
                    .Connected => .Connected,
                    .Disconnected => .Disconnected,
                });
            }
        }

        fn syncPeer(self: *Self) void {
            const generation: ?u64 = if (self.cli.state == .Connected) self.cli.generation else null;
            if (self.peer.generation == generation) return;
            self.resetChannelState();
            self.peer.generation = generation;
        }

        fn flushOutgoing(self: *Self, scratch: []u8) void {
            while (self.cli.peekOutgoing()) |out| {
                defer self.cli.consumeOutgoing();
                if (out.owner) |owner| {
                    if (self.cli.state != .Connected or self.cli.generation != owner) continue;
                }
                const len = packet_mod.serialize(opts, out.packet, scratch) catch continue;
                self.socket.sendto(out.addr, scratch[0..len]);
            }
        }

        fn drainIncoming(self: *Self, now: u64, scratch: []u8) void {
            while (self.cli.peekMessage()) |message| {
                const raw = message.*;
                self.cli.consumeMessage();
                defer self.cli.releasePayload(raw.payload);
                if (self.peer.generation != raw.generation) continue;
                const data = self.cli.payloadData(raw.payload);
                inline for (opts.channels, 0..) |_, channel_id| {
                    if (raw.header.channel_id == channel_id) {
                        self.handleChannelIncoming(channel_id, raw.header, data, now, scratch);
                    }
                }
            }
        }

        fn handleChannelIncoming(self: *Self, comptime channel_id: usize, header: packet_mod.PayloadHeader, data: []const u8, now: u64, scratch: []u8) void {
            const state = &self.channel_states[channel_id];
            if (header.is_ack) {
                if (self.sendState(channel_id)) |send| {
                    if (send.handleAck(header.seq, now, self.allocator, self.sendUsage(channel_id))) |sample| {
                        self.rtt_state.update(sample);
                    }
                }
                return;
            }
            if (state.recv.accept(header, data, now, self.allocator, self.receiveUsage(channel_id), opts.peer_receive_limits, opts.total_receive_limits)) {
                const ack: packet_mod.PayloadHeader = .{ .channel_id = header.channel_id, .seq = header.seq, .is_ack = true };
                const wire = packet_mod.serializePayload(opts, ack, &.{}, scratch) catch unreachable;
                self.socket.sendto(self.cli.config.server_addr, wire);
            }
        }

        fn drainOrdered(self: *Self, now: u64) void {
            inline for (opts.channels, 0..) |_, channel_id| {
                self.channel_states[channel_id].recv.drainOrdered(now, self.allocator, self.receiveUsage(channel_id), opts.peer_receive_limits, opts.total_receive_limits);
            }
        }

        pub fn sendOnChannel(self: *Self, channel_id: u8, data: []const u8) TransportClientError!void {
            if (self.cli.state != .Connected) return error.InvalidState;
            self.syncPeer();
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) return self.admit(index, data);
            }
            return error.InvalidChannel;
        }

        /// Effective pending capacity, including replacement credit for UnreliableLatest.
        pub fn sendCapacity(self: *const Self, channel_id: u8) TransportClientError!root.QueueLimits {
            if (self.cli.state != .Connected) return error.InvalidState;
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) return self.capacity(index);
            }
            return error.InvalidChannel;
        }

        fn admit(self: *Self, comptime channel_id: usize, data: []const u8) TransportClientError!void {
            const config = opts.channels[channel_id];
            if (data.len > channel_mod.messageLimit(config, opts.max_payload_size)) return error.MessageTooLarge;
            const available = self.capacity(channel_id);
            if (!available.fits(data.len)) return error.WouldBlock;
            var fragmented = false;
            var count: u16 = 1;
            if (config.frag_config) |cfg| {
                fragmented = cfg.policy == .always or data.len > opts.max_payload_size;
                if (fragmented and data.len > 0) count = @intCast((data.len - 1) / cfg.fragment_size + 1);
            }

            const send = self.sendState(channel_id).?;
            try send.admit(self.allocator, self.sendUsage(channel_id), available, data, fragmented, count);
        }

        fn capacity(self: *const Self, comptime channel_id: usize) root.QueueLimits {
            const peer_used = self.peer.send_used;
            const send = &self.channel_states[channel_id].send;
            return send.capacity(peer_used, self.total_send_used, opts.peer_send_limits, opts.total_send_limits);
        }

        fn sendState(self: *Self, comptime channel_id: usize) ?*ChannelState(channel_id).Send {
            return &self.channel_states[channel_id].send;
        }

        fn sendUsage(self: *Self, comptime channel_id: usize) storage.Usage {
            return .{ .channel = &self.sendState(channel_id).?.used, .peer = &self.peer.send_used, .total = &self.total_send_used };
        }

        fn receiveUsage(self: *Self, comptime channel_id: usize) storage.Usage {
            return .{ .channel = &self.channel_states[channel_id].recv.used, .peer = &self.peer.receive_used, .total = &self.total_receive_used };
        }

        pub fn schedulingPeer(self: *Self, _: usize) ?*scheduler.Peer {
            if (self.peer.generation == null) return null;
            return &self.peer.scheduling;
        }

        pub fn schedulingChannel(self: *Self, _: usize, index: usize) *scheduler.Channel {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) return &self.channel_states[channel_id].scheduling;
            }
            unreachable;
        }

        pub fn peekTransmission(self: *Self, _: usize, index: usize, now: u64) ?send_state.Candidate {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) {
                    const send = self.sendState(channel_id) orelse return null;
                    return send.peekCandidate(@intCast(channel_id), now, self.rtt_state.rto(opts.reliable_resend_ns));
                }
            }
            unreachable;
        }

        pub fn transmit(self: *Self, _: usize, index: usize, candidate: send_state.Candidate, now: u64, scratch: []u8) void {
            inline for (opts.channels, 0..) |_, channel_id| {
                if (index == channel_id) {
                    self.socket.sendto(self.cli.config.server_addr, scheduler.writeData(opts, candidate, scratch));

                    self.sendState(channel_id).?.commitSent(candidate, now, self.allocator, self.sendUsage(channel_id));
                    return;
                }
            }
            unreachable;
        }

        pub fn connect(self: *Self) TransportClientError!void {
            try self.cli.connect();
        }

        pub fn connectSecure(self: *Self, token: ConnectTokenType) TransportClientError!void {
            try self.cli.connectSecure(token);
        }

        pub fn disconnect(self: *Self) void {
            if (self.cli.state != .Connected) return;
            // Retired data must not occupy the slot for the disconnect control packet.
            self.cli.outgoing.clear();
            self.cli.disconnect();
            self.syncPeer();
        }

        pub fn pollEvent(self: *Self) ?Event {
            // Copy-out convenience API.
            return self.events.popFront();
        }

        pub fn pollMessage(self: *Self) ?Message {
            // Copy-out convenience API built on top of the zero-copy message view.
            // Note: assembled (fragmented) messages are truncated to max_payload_size bytes.
            // Use peekMessage/messageData/consumeMessage for full access to large messages.
            const msg = self.peekMessage() orelse return null;
            const data = self.messageData(msg);
            const copy_len = @min(data.len, max_payload_size);
            var owned: Message = .{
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
            if (self.peer.generation != msg.generation) return &.{};
            inline for (opts.channels, 0..) |_, channel_id| {
                if (msg.channel_id == channel_id) return self.channel_states[channel_id].recv.pool.data(msg.payload) orelse &.{};
            }
            unreachable;
        }

        pub fn consumeMessage(self: *Self) void {
            const msg = self.messages.popFront() orelse return;

            inline for (opts.channels, 0..) |_, channel_id| {
                if (msg.channel_id == channel_id) {
                    self.channel_states[channel_id].recv.release(msg.payload, self.allocator, self.receiveUsage(channel_id));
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

                const generation = self.peer.generation orelse {
                    missed += 1;
                    continue;
                };
                var published = false;
                inline for (opts.channels, 0..) |_, channel_id| {
                    if (index % opts.channels.len == channel_id) {
                        if (self.channel_states[channel_id].recv.takeReady()) |handle| {
                            _ = self.messages.pushBack(.{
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

        pub fn getStateMachine(self: *Self) *Cli {
            return &self.cli;
        }

        fn resetChannelState(self: *Self) void {
            self.messages.clear();
            self.send_cursor = .{};
            self.ready_cursor = 0;
            self.total_send_used = self.total_send_used.remaining(self.peer.send_used);
            self.total_receive_used = self.total_receive_used.remaining(self.peer.receive_used);
            self.peer = .{};
            inline for (opts.channels, 0..) |_, index| self.channel_states[index].deinit(self.allocator);
            self.rtt_state = .{};
        }
    };
}
