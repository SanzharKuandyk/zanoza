const std = @import("std");
const root = @import("../root.zig");
const channel = @import("../channel.zig");
const scheduler = @import("../transport/scheduler.zig");

fn requirePowerOfTwo(comptime name: []const u8, comptime value: usize) void {
    if (value == 0 or (value & (value - 1)) != 0)
        @compileError(name ++ " must be a power of two and greater than zero");
}

pub fn validate(comptime opts: root.Options) void {
    comptime {
        @setEvalBranchQuota(100000);
        if (opts.max_clients == 0)
            @compileError("Options.max_clients must be greater than zero");

        const pending_cap = opts.max_pending_clients orelse blk: {
            const mul = @mulWithOverflow(opts.max_clients, 2);
            if (mul[1] != 0)
                @compileError("Options.max_clients is too large to derive default max_pending_clients");
            break :blk mul[0];
        };
        if (pending_cap == 0)
            @compileError("Options.max_pending_clients must be greater than zero");
        requirePowerOfTwo("Options.nonce_window", opts.nonce_window);
        requirePowerOfTwo("Options.outgoing_queue_size", opts.outgoing_queue_size);
        requirePowerOfTwo("Options.events_queue_size", opts.events_queue_size);
        requirePowerOfTwo("Options.messages_queue_size", opts.messages_queue_size);

        if (opts.ConnectToken == void) {
            if (opts.max_token_addresses == 0)
                @compileError("Options.max_token_addresses must be greater than zero");
            if (opts.max_token_addresses > std.math.maxInt(u8))
                @compileError("Options.max_token_addresses must fit in u8");
        }

        if (opts.max_payload_size == 0)
            @compileError("Options.max_payload_size must be greater than zero");
        // Payload packets encode length in a u16 on the wire.
        if (opts.max_payload_size > std.math.maxInt(u16))
            @compileError("Options.max_payload_size must fit in the packet u16 length field");

        if (opts.channels.len == 0)
            @compileError("Options.channels must have at least one entry");
        if (opts.channels.len > 128)
            @compileError("Options.channels supports at most 128 entries");

        for (opts.channels) |ch| {
            switch (ch.kind) {
                .ReliableOrdered, .ReliableUnordered => {
                    validateWindow("ChannelConfig.reliable_buffer", ch.reliable_buffer);
                    if (ch.kind == .ReliableUnordered) {
                        validateWindow("ChannelConfig.unordered_recv_window", ch.unordered_recv_window);
                        if (ch.unordered_recv_window < ch.reliable_buffer)
                            @compileError("unordered_recv_window must cover reliable_buffer");
                    } else if (ch.ordered_recv_window != 0) {
                        validateWindow("ChannelConfig.ordered_recv_window", ch.ordered_recv_window);
                    }
                },
                else => {},
            }
            if (ch.frag_config) |cfg| {
                if (cfg.frag_assembly_slots == 0)
                    @compileError("FragConfig.frag_assembly_slots must be greater than zero");
                if (ch.kind == .UnreliableLatest)
                    @compileError("UnreliableLatest channels do not support fragmentation; use Unreliable instead");
                if (cfg.fragment_size == 0)
                    @compileError("FragConfig.fragment_size must be greater than zero");
                if (cfg.fragment_size > opts.max_payload_size)
                    @compileError("FragConfig.fragment_size exceeds max_payload_size");
            }
            const max_message = channel.messageLimit(ch, opts.max_payload_size);
            if (max_message > channel.framingLimit(ch, opts.max_payload_size))
                @compileError("ChannelConfig.max_message_size exceeds the channel framing limit");
            validateLimits("ChannelConfig.send_limits", ch.send_limits, max_message);
            validateLimits("ChannelConfig.receive_limits", ch.receive_limits, max_message);
            validateLimits("Options.peer_send_limits", opts.peer_send_limits, max_message);
            validateLimits("Options.total_send_limits", opts.total_send_limits, max_message);
            validateLimits("Options.peer_receive_limits", opts.peer_receive_limits, max_message);
            validateLimits("Options.total_receive_limits", opts.total_receive_limits, max_message);
        }
        if (opts.send_bytes_per_tick < scheduler.largestPacket(opts))
            @compileError("Options.send_bytes_per_tick must fit one maximum channel-data packet");
    }
}

fn validateWindow(comptime name: []const u8, comptime value: usize) void {
    requirePowerOfTwo(name, value);
    if (value > 16384) @compileError(name ++ " must be at most 16384");
}

fn validateLimits(comptime name: []const u8, comptime limits: root.QueueLimits, comptime max_message: usize) void {
    if (limits.max_messages == 0) @compileError(name ++ ".max_messages must be positive");
    if (limits.max_bytes < max_message) @compileError(name ++ ".max_bytes must fit one maximum-sized message");
}
