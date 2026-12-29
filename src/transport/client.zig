const std = @import("std");
const TransportClientError = @import("error.zig").TransportClientError;
const root = @import("../root.zig");
const validation = @import("../validation/root.zig");
const packet_mod = @import("../packet.zig");
const client_mod = @import("../client/client.zig");
const config_mod = @import("../channel/config.zig");
const rtt_mod = @import("../channel/rtt.zig");
const state_mod = @import("../channel/state.zig");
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
    const Pool = Cli.PayloadPool;
    const PoolRef = Pool.Ref;
    const max_packet_size = packet_mod.maxPacketSize(opts);
    const max_payload_size = opts.max_payload_size;

    const States = state_mod.States(opts.channels, PoolRef, .embedded);
    const initial_states = state_mod.initStates(opts.channels, PoolRef, .embedded);

    const ConnectTokenType = if (opts.ConnectToken == void)
        @import("../handshake.zig").DefaultConnectToken(opts.user_data_size, opts.max_token_addresses)
    else
        opts.ConnectToken;

    return struct {
        const Self = @This();
        pub const Error = TransportClientError;
        /// Constructor errors include the selected socket implementation's open errors.
        pub const InitError = Error || socket_mod.OpenError(Socket);

        fn ChannelState(comptime channel_id: u8) type {
            return state_mod.ChannelState(opts.channels[channel_id], PoolRef, .embedded);
        }

        pub const max_message_size = max_payload_size;
        pub const Event = enum { Connected, Disconnected };

        pub const Message = struct {
            channel_id: u8,
            data: [max_payload_size]u8,
            len: usize,
        };

        pub const MessageView = struct {
            channel_id: u8,
            ref: PoolRef,
        };

        cli: Cli,
        socket: Socket,
        allocator: std.mem.Allocator,
        send_pool: Pool,
        channel_states: States,
        rtt_state: rtt_mod.RttState,
        events: RingQueue(Event, opts.events_queue_size),
        messages: RingQueue(MessageView, opts.messages_queue_size),

        pub fn init(config: root.ClientConfig, bind_addr: root.Address) InitError!Self {
            const socket = try Socket.open(bind_addr);
            errdefer {
                var s = socket;
                s.close();
            }
            return initWithSocket(config, socket);
        }

        pub fn initWithSocket(config: root.ClientConfig, socket: Socket) TransportClientError!Self {
            const cli = try Cli.init(config);
            return .{
                .cli = cli,
                .socket = socket,
                .allocator = std.heap.page_allocator,
                .send_pool = Pool.init(),
                .channel_states = initial_states,
                .rtt_state = .{},
                .events = .{},
                .messages = .{},
            };
        }

        pub fn deinit(self: *Self) void {
            self.clearMessages();
            self.resetChannelState();
            self.send_pool.deinit(self.allocator);
            self.cli.payload_pool.deinit(self.allocator);
            self.socket.close();
            self.cli.deinit();
        }

        pub fn tick(self: *Self) void {
            self.cli.updateNow();
            const now_ns = self.cli.getCurrentTime();

            self.flushOutgoing();

            var buf: [max_packet_size]u8 = undefined;
            while (self.socket.recvfrom(&buf)) |result| {
                if (!AddressKey.eql(
                    AddressKey.fromAddress(result.addr),
                    AddressKey.fromAddress(self.cli.config.server_addr),
                )) continue;

                self.cli.handlePacket(buf[0..result.len]) catch {};
            }

            while (self.cli.peekEvent()) |ev| {
                switch (ev.*) {
                    .Connected => {
                        self.resetChannelState();
                        _ = self.events.pushBack(.Connected);
                    },
                    .Disconnected => {
                        self.resetChannelState();
                        _ = self.events.pushBack(.Disconnected);
                    },
                }
                self.cli.consumeEvent();
            }

            // Drain SM message queue (payloads from wire -> pool).
            while (self.cli.peekMessage()) |raw| {
                const ref = raw.payload;
                const header = raw.header;
                self.cli.consumeMessage();
                self.handleIncoming(header, ref);
            }

            self.flushOutgoing();
            self.flushChannelSends(now_ns);
            self.flushOutgoing();
        }

        fn flushOutgoing(self: *Self) void {
            var buf: [max_packet_size]u8 = undefined;
            while (self.cli.peekOutgoing()) |out| {
                const len = packet_mod.serialize(opts, out.packet, buf[0..]) catch {
                    self.cli.consumeOutgoing();
                    continue;
                };
                self.socket.sendto(out.addr, buf[0..len]);
                self.cli.consumeOutgoing();
            }
        }

        fn handleIncoming(self: *Self, hdr: packet_mod.PayloadHeader, ref: PoolRef) void {
            inline for (opts.channels, 0..) |_, index| {
                if (hdr.channel_id == index) return self.handleChannelIncoming(@intCast(index), hdr, ref);
            }
            self.cli.releasePayload(ref);
        }

        fn handleChannelIncoming(self: *Self, comptime channel_id: u8, hdr: packet_mod.PayloadHeader, ref: PoolRef) void {
            const kind = comptime opts.channels[channel_id].kind;
            if (hdr.is_ack) {
                self.handleAck(channel_id, kind, hdr.seq);
                self.cli.payload_pool.free(self.allocator, ref);
                return;
            }

            const recv = &self.channel_states[channel_id].recv;
            const now_ns = self.cli.getCurrentTime();
            const result = recv.receive(hdr, ref, &self.cli.payload_pool, self.allocator, now_ns);
            if (result.ack) self.sendAck(channel_id, hdr.seq);
            if (result.deliver) |msg_ref| self.enqueueMessage(channel_id, msg_ref);

            while (recv.takeReady(&self.cli.payload_pool, self.allocator, now_ns)) |ready_ref| {
                self.enqueueMessage(channel_id, ready_ref);
            }
        }

        fn flushChannelSends(self: *Self, now_ns: u64) void {
            if (self.cli.state != .Connected) return;
            var scratch: [max_packet_size]u8 = undefined;
            const rto = self.rtt_state.rto(opts.reliable_resend_ns);
            inline for (opts.channels, 0..) |_, channel_id| {
                const send = &self.channel_states[channel_id].send;
                while (send.peekNext(&self.send_pool, @intCast(channel_id), now_ns, rto)) |view| {
                    const len = packet_mod.serializePayload(opts, view.header, view.data, &scratch) catch break;
                    self.socket.sendto(self.cli.config.server_addr, scratch[0..len]);
                    send.commitSent(view, now_ns, &self.send_pool, self.allocator);
                }
            }
        }

        pub fn sendOnChannel(self: *Self, channel_id: u8, data: []const u8) TransportClientError!void {
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) return self.sendOnConfiguredChannel(@intCast(index), data);
            }
            return error.InvalidChannel;
        }

        fn sendOnConfiguredChannel(self: *Self, comptime channel_id: u8, data: []const u8) TransportClientError!void {
            if (self.cli.state != .Connected) return error.InvalidState;

            const config = comptime opts.channels[channel_id];
            var fragmented = false;
            var fragment_count: usize = 1;
            if (config.fragment) |cfg| {
                if (cfg.policy == .always or data.len > max_payload_size) {
                    if (data.len > std.math.maxInt(u16)) return error.MessageTooLarge;
                    fragment_count = if (data.len == 0) 1 else (data.len - 1) / cfg.fragment_size + 1;
                    if (fragment_count > std.math.maxInt(u8)) return error.MessageTooLarge;
                    fragmented = true;
                }
            }
            if (!fragmented and data.len > max_payload_size) return error.MessageTooLarge;

            const send = &self.channel_states[channel_id].send;
            if (!send.hasSpace()) return error.QueueFull;
            const ref = self.send_pool.allocCopyAny(self.allocator, data) catch |err| return switch (err) {
                error.PoolFull => error.QueueFull,
                error.OutOfMemory => error.OutOfMemory,
            };
            send.enqueue(ref, fragmented, @intCast(fragment_count)) catch unreachable;
        }

        pub fn connect(self: *Self) TransportClientError!void {
            try self.cli.connect();
        }

        pub fn connectSecure(self: *Self, token: ConnectTokenType) TransportClientError!void {
            try self.cli.connectSecure(token);
        }

        pub fn disconnect(self: *Self) void {
            self.cli.disconnect();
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
            return self.cli.payload_pool.slice(msg.ref);
        }

        pub fn consumeMessage(self: *Self) void {
            const msg = self.messages.popFront() orelse return;
            self.cli.payload_pool.free(self.allocator, msg.ref);
        }

        pub fn getStateMachine(self: *Self) *Cli {
            return &self.cli;
        }

        fn sendAck(self: *Self, comptime channel_id: u8, seq: u16) void {
            const out = self.cli.reservePayloadSlot() catch return;
            out.packet.Payload.header = .{ .channel_id = channel_id, .seq = seq, .is_ack = true };
        }

        fn handleAck(self: *Self, comptime channel_id: u8, comptime kind: config_mod.ChannelKind, seq: u16) void {
            const now_ns = self.cli.getCurrentTime();
            const sample: ?u64 = switch (kind) {
                .ReliableOrdered, .ReliableUnordered => self.channel_states[channel_id].send.handleAck(seq, now_ns, &self.send_pool, self.allocator),
                else => null,
            };
            if (sample) |rtt_sample| {
                self.rtt_state.update(rtt_sample);
            }
        }

        fn enqueueMessage(self: *Self, channel_id: u8, ref: PoolRef) void {
            if (!self.messages.pushBack(.{
                .channel_id = channel_id,
                .ref = ref,
            })) {
                self.cli.payload_pool.free(self.allocator, ref);
            }
        }

        fn resetChannelState(self: *Self) void {
            inline for (opts.channels, 0..) |_, index| {
                self.channel_states[index].deinit(&self.send_pool, &self.cli.payload_pool, self.allocator);
            }
            self.rtt_state = .{};
        }

        fn clearMessages(self: *Self) void {
            while (self.messages.popFront()) |msg| {
                self.cli.payload_pool.free(self.allocator, msg.ref);
            }
        }
    };
}
