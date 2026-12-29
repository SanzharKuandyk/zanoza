const std = @import("std");
const TransportServerError = @import("error.zig").TransportServerError;
const root = @import("../root.zig");
const validation = @import("../validation/root.zig");
const packet_mod = @import("../packet.zig");
const server_mod = @import("../server/server.zig");
const config_mod = @import("../channel/config.zig");
const rtt_mod = @import("../channel/rtt.zig");
const state_mod = @import("../channel/state.zig");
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
    const Pool = Srv.PayloadPool;
    const PoolRef = Pool.Ref;
    const PayloadHeader = packet_mod.PayloadHeader;
    const max_packet_size = packet_mod.maxPacketSize(opts);
    const max_user_data = opts.max_payload_size;

    const States = state_mod.States(opts.channels, PoolRef, .lazy);
    const initial_states = state_mod.initStates(opts.channels, PoolRef, .lazy);

    return struct {
        const Self = @This();
        pub const Error = TransportServerError;
        /// Constructor errors include the selected socket implementation's open errors.
        pub const InitError = Error || socket_mod.OpenError(Socket);

        fn ChannelState(comptime channel_id: u8) type {
            return state_mod.ChannelState(opts.channels[channel_id], PoolRef, .lazy);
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

        pub const MessageView = struct {
            cid: u64,
            channel_id: u8,
            ref: PoolRef,
        };

        srv: Srv,
        socket: Socket,
        send_pool: *Pool,
        channel_states: *[opts.max_clients]States,
        rtt_state: *[opts.max_clients]rtt_mod.RttState,
        allocator: std.mem.Allocator,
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
            const send_pool = try allocator.create(Pool);
            errdefer allocator.destroy(send_pool);
            send_pool.* = Pool.init();

            const channel_states = try allocator.create([opts.max_clients]States);
            errdefer allocator.destroy(channel_states);
            for (channel_states) |*states| states.* = initial_states;

            const rtt_state = try allocator.create([opts.max_clients]rtt_mod.RttState);
            errdefer allocator.destroy(rtt_state);
            rtt_state.* = @splat(.{});
            const srv = try Srv.init(allocator, config);
            return .{
                .srv = srv,
                .socket = socket,
                .send_pool = send_pool,
                .channel_states = channel_states,
                .rtt_state = rtt_state,
                .allocator = allocator,
                .events = .{},
                .messages = .{},
            };
        }

        pub fn deinit(self: *Self) void {
            self.clearMessages();
            for (0..opts.max_clients) |slot| self.resetClientChannelState(slot);
            self.send_pool.deinit(self.allocator);
            self.srv.payload_pool.deinit(self.allocator);
            self.srv.deinit();
            self.socket.close();
            self.allocator.destroy(self.send_pool);
            self.allocator.destroy(self.channel_states);
            self.allocator.destroy(self.rtt_state);
        }

        pub fn tick(self: *Self) void {
            self.srv.updateNow();
            const now_ns = self.srv.getCurrentTime();

            var buf: [max_packet_size]u8 = undefined;
            while (self.socket.recvfrom(&buf)) |result| {
                self.srv.handlePacket(result.addr, buf[0..result.len]) catch {};
            }

            while (self.srv.peekEvent()) |ev| {
                switch (ev.*) {
                    .ClientConnected => |e| {
                        self.resetClientChannelState(@intCast(e.cid));
                        _ = self.events.pushBack(.{ .ClientConnected = .{
                            .cid = e.cid,
                            .addr = e.addr,
                            .user_data = e.user_data,
                        } });
                    },
                    .ClientDisconnected => |e| {
                        self.resetClientChannelState(@intCast(e.cid));
                        _ = self.events.pushBack(.{ .ClientDisconnected = .{
                            .cid = e.cid,
                            .addr = e.addr,
                        } });
                    },
                }
                self.srv.consumeEvent();
            }

            // Drain SM message queue (payloads from wire -> pool).
            while (self.srv.peekMessage()) |message| {
                const raw = message.*;
                self.srv.consumeMessage();

                // A later datagram in this tick may have disconnected this client.
                const conn = if (self.srv.clients[raw.slot]) |*conn| conn else {
                    self.srv.releasePayload(raw.payload);
                    continue;
                };
                if (conn.sequence != raw.connection_sequence) {
                    self.srv.releasePayload(raw.payload);
                    continue;
                }
                self.handleIncoming(raw.slot, raw.header, raw.payload);
            }

            self.flushChannelSends(now_ns);
            self.flushOutgoing();
        }

        fn flushOutgoing(self: *Self) void {
            var buf: [max_packet_size]u8 = undefined;
            while (self.srv.peekOutgoing()) |out| {
                const len = packet_mod.serialize(opts, out.packet, buf[0..]) catch {
                    self.srv.consumeOutgoing();
                    continue;
                };
                self.socket.sendto(out.addr, buf[0..len]);
                self.srv.consumeOutgoing();
            }
        }

        fn handleIncoming(self: *Self, slot: usize, hdr: PayloadHeader, ref: PoolRef) void {
            inline for (opts.channels, 0..) |_, index| {
                if (hdr.channel_id == index) return self.handleChannelIncoming(slot, @intCast(index), hdr, ref);
            }
            self.srv.releasePayload(ref);
        }

        fn handleChannelIncoming(self: *Self, slot: usize, comptime channel_id: u8, hdr: PayloadHeader, ref: PoolRef) void {
            const kind = comptime opts.channels[channel_id].kind;
            if (hdr.is_ack) {
                self.handleAck(slot, channel_id, kind, hdr.seq);
                self.srv.payload_pool.free(self.allocator, ref);
                return;
            }

            const recv = &self.channel_states[slot][channel_id].recv;
            const now_ns = self.srv.getCurrentTime();
            const result = recv.receive(hdr, ref, &self.srv.payload_pool, self.allocator, now_ns);
            if (result.ack) self.sendAck(slot, channel_id, hdr.seq);
            if (result.deliver) |msg_ref| self.enqueueMessage(slot, channel_id, msg_ref);

            while (recv.takeReady(&self.srv.payload_pool, self.allocator, now_ns)) |ready_ref| {
                self.enqueueMessage(slot, channel_id, ready_ref);
            }
        }

        fn flushChannelSends(self: *Self, now_ns: u64) void {
            var scratch: [max_packet_size]u8 = undefined;
            for (self.srv.addr_to_slot.values()) |slot| {
                const conn = &(self.srv.clients[slot] orelse continue);
                const rto = self.rtt_state[slot].rto(opts.reliable_resend_ns);
                inline for (opts.channels, 0..) |_, channel_id| {
                    if (self.channel_states[slot][channel_id].send) |send| {
                        while (send.peekNext(self.send_pool, @intCast(channel_id), now_ns, rto)) |view| {
                            const len = packet_mod.serializePayload(opts, view.header, view.data, &scratch) catch break;
                            self.socket.sendto(conn.addr, scratch[0..len]);
                            conn.last_send = now_ns;
                            send.commitSent(view, now_ns, self.send_pool, self.allocator);
                        }
                    }
                }
            }
        }

        pub fn sendOnChannel(self: *Self, cid: u64, channel_id: u8, data: []const u8) TransportServerError!void {
            inline for (opts.channels, 0..) |_, index| {
                if (channel_id == index) {
                    const slot = try self.srv.getClientSlot(cid);
                    return self.sendOnConfiguredChannel(slot, @intCast(index), data);
                }
            }
            return error.InvalidChannel;
        }

        fn sendOnConfiguredChannel(self: *Self, slot: usize, comptime channel_id: u8, data: []const u8) TransportServerError!void {
            const config = comptime opts.channels[channel_id];
            var fragmented = false;
            var fragment_count: usize = 1;
            if (config.fragment) |cfg| {
                if (cfg.policy == .always or data.len > max_user_data) {
                    if (data.len > std.math.maxInt(u16)) return error.MessageTooLarge;
                    fragment_count = if (data.len == 0) 1 else (data.len - 1) / cfg.fragment_size + 1;
                    if (fragment_count > std.math.maxInt(u8)) return error.MessageTooLarge;
                    fragmented = true;
                }
            }
            if (!fragmented and data.len > max_user_data) return error.MessageTooLarge;

            const field = &self.channel_states[slot][channel_id].send;
            if (field.*) |existing| {
                if (!existing.hasSpace()) return error.QueueFull;
                const ref = self.send_pool.allocCopyAny(self.allocator, data) catch |err| return switch (err) {
                    error.PoolFull => error.QueueFull,
                    error.OutOfMemory => error.OutOfMemory,
                };
                existing.enqueue(ref, fragmented, @intCast(fragment_count)) catch unreachable;
                return;
            }
            const send = try self.allocator.create(ChannelState(channel_id).Send);
            errdefer self.allocator.destroy(send);
            send.* = .{};
            const ref = self.send_pool.allocCopyAny(self.allocator, data) catch |err| return switch (err) {
                error.PoolFull => error.QueueFull,
                error.OutOfMemory => error.OutOfMemory,
            };
            send.enqueue(ref, fragmented, @intCast(fragment_count)) catch unreachable;
            field.* = send;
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
            return self.srv.payload_pool.slice(msg.ref);
        }

        pub fn consumeMessage(self: *Self) void {
            const msg = self.messages.popFront() orelse return;
            self.srv.payload_pool.free(self.allocator, msg.ref);
        }

        pub fn getStateMachine(self: *Self) *Srv {
            return &self.srv;
        }

        fn sendAck(self: *Self, slot: usize, comptime channel_id: u8, seq: u16) void {
            const out = self.srv.reservePayloadAt(slot) catch return;
            out.packet.Payload.header = .{ .channel_id = channel_id, .seq = seq, .is_ack = true };
        }

        fn handleAck(self: *Self, slot: usize, comptime channel_id: u8, comptime kind: config_mod.ChannelKind, seq: u16) void {
            const now_ns = self.srv.getCurrentTime();
            const sample: ?u64 = switch (kind) {
                .ReliableOrdered, .ReliableUnordered => blk: {
                    const send = self.channel_states[slot][channel_id].send orelse break :blk null;
                    break :blk send.handleAck(seq, now_ns, self.send_pool, self.allocator);
                },
                else => null,
            };

            if (sample) |rtt_sample| {
                self.rtt_state[slot].update(rtt_sample);
            }
        }

        fn enqueueMessage(self: *Self, slot: usize, channel_id: u8, ref: PoolRef) void {
            if (!self.messages.pushBack(.{
                .cid = self.srv.clients[slot].?.cid,
                .channel_id = channel_id,
                .ref = ref,
            })) {
                self.srv.payload_pool.free(self.allocator, ref);
            }
        }

        fn resetClientChannelState(self: *Self, slot: usize) void {
            inline for (opts.channels, 0..) |_, index| {
                self.channel_states[slot][index].deinit(self.send_pool, &self.srv.payload_pool, self.allocator);
            }
            self.rtt_state[slot] = .{};
        }

        fn clearMessages(self: *Self) void {
            while (self.messages.popFront()) |msg| {
                self.srv.payload_pool.free(self.allocator, msg.ref);
            }
        }
    };
}
