//! Channel storage generated from each channel's comptime configuration.

const std = @import("std");
const channel = @import("channel.zig");

/// Clients embed send buffers. Servers allocate them on first use.
pub const SendStorage = enum { embedded, lazy };

const send = @import("send_state.zig");
const receive = @import("receive_state.zig");
const scheduler = @import("transport/scheduler.zig");

pub fn ChannelState(comptime config: channel.ChannelConfig, comptime payload_size: usize, comptime storage: SendStorage) type {
    const SendState = send.State(config, payload_size);
    const Recv = receive.State(config, payload_size);
    return struct {
        pub const Send = SendState;

        send: if (storage == .lazy) ?*Send else Send = if (storage == .lazy) null else .{},
        recv: Recv = .{},
        scheduling: scheduler.Channel = .{},

        pub fn deinit(self: *@This(), allocator: std.mem.Allocator) void {
            if (storage == .lazy) {
                if (self.send) |state| {
                    state.deinit(allocator);
                    allocator.destroy(state);
                }
            } else {
                self.send.deinit(allocator);
            }
            self.recv.deinit(allocator);
            self.* = .{};
        }
    };
}

pub fn States(comptime configs: []const channel.ChannelConfig, comptime payload_size: usize, comptime storage: SendStorage) type {
    @setEvalBranchQuota(100000);
    var types: [configs.len]type = undefined;
    for (configs, 0..) |config, index| {
        types[index] = ChannelState(config, payload_size, storage);
    }
    return @Tuple(&types);
}

pub fn initStates(comptime configs: []const channel.ChannelConfig, comptime payload_size: usize, comptime storage: SendStorage) States(configs, payload_size, storage) {
    var states: States(configs, payload_size, storage) = undefined;
    inline for (configs, 0..) |_, index| states[index] = .{};
    return states;
}
