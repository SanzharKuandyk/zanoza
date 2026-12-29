const std = @import("std");
const ChannelConfig = @import("config.zig").ChannelConfig;
const SendState = @import("send.zig").SendState;
const RecvState = @import("recv.zig").RecvState;

/// Clients embed send buffers. Servers allocate them on first use.
pub const SendStorage = enum { embedded, lazy };

/// Each channel owns one SendState and one RecvState sharing the same `Ref` type.
pub fn ChannelState(comptime config: ChannelConfig, comptime Ref: type, comptime storage: SendStorage) type {
    return struct {
        pub const Send = SendState(config, Ref);
        pub const Recv = RecvState(config, Ref);

        const StoredSend = if (storage == .lazy) ?*Send else Send;

        send: StoredSend = if (storage == .lazy) null else .{},
        recv: Recv = .{},

        pub fn deinit(self: *@This(), send_pool: anytype, recv_pool: anytype, allocator: std.mem.Allocator) void {
            if (storage == .lazy) {
                if (self.send) |send| {
                    send.deinit(send_pool, allocator);
                    allocator.destroy(send);
                }
            } else {
                self.send.deinit(send_pool, allocator);
            }
            self.recv.deinit(recv_pool, allocator);
            self.* = .{};
        }
    };
}

pub fn States(comptime configs: []const ChannelConfig, comptime Ref: type, comptime storage: SendStorage) type {
    var types: [configs.len]type = undefined;
    for (configs, 0..) |config, index| {
        types[index] = ChannelState(config, Ref, storage);
    }
    return @Tuple(&types);
}

pub fn initStates(comptime configs: []const ChannelConfig, comptime Ref: type, comptime storage: SendStorage) States(configs, Ref, storage) {
    var states: States(configs, Ref, storage) = undefined;
    inline for (configs, 0..) |_, index| states[index] = .{};
    return states;
}
