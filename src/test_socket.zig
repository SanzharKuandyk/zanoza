const root = @import("root.zig");
const packet = @import("packet.zig");
const RingQueue = @import("ring_buffer.zig").RingQueue;

pub fn Network(comptime opts: root.Options, comptime endpoint_count: usize) type {
    return struct {
        const Self = @This();
        const PacketBytes = struct {
            source: usize,
            len: usize,
            data: [packet.maxPacketSize(opts)]u8,
        };
        const Capture = struct { source: usize, destination: usize, header: packet.PayloadHeader, size: usize };
        const Rule = struct { source: usize, ack: bool, seq: u16 };

        queues: [endpoint_count]RingQueue(PacketBytes, 128) = @splat(.{}),
        captures: RingQueue(Capture, 4096) = .{},
        drop: ?Rule = null,
        duplicate: ?Rule = null,
        delay: ?Rule = null,
        delayed: ?struct { destination: usize, datagram: PacketBytes } = null,

        pub fn address(index: usize) root.Address {
            return .{ .ip4 = .{ .bytes = .{ 127, 0, 0, 1 }, .port = @intCast(30000 + index) } };
        }

        pub fn endpoint(self: *Self, index: usize) Socket {
            return .{ .network = self, .index = index };
        }

        pub fn releaseDelayed(self: *Self) void {
            const delayed = self.delayed orelse return;
            if (!self.queues[delayed.destination].pushBack(delayed.datagram)) unreachable;
            self.delayed = null;
        }

        fn matches(rule: ?Rule, value: Capture) bool {
            const selected = rule orelse return false;
            return selected.source == value.source and selected.ack == value.header.is_ack and selected.seq == value.header.seq;
        }

        pub const Socket = struct {
            network: *Self,
            index: usize,

            pub fn open(_: root.Address) error{NotSupported}!Socket {
                return error.NotSupported;
            }

            pub fn close(_: *Socket) void {}

            pub fn recvfrom(self: *Socket, output: []u8) ?@import("transport/socket.zig").RecvResult {
                const datagram = self.network.queues[self.index].popFront() orelse return null;
                @memcpy(output[0..datagram.len], datagram.data[0..datagram.len]);
                return .{ .addr = address(datagram.source), .len = datagram.len };
            }

            pub fn sendto(self: *Socket, destination: root.Address, bytes: []const u8) void {
                const index = destination.ip4.port - 30000;
                if (index >= endpoint_count) return;
                const network = self.network;
                var datagram: PacketBytes = .{ .source = self.index, .len = bytes.len, .data = undefined };
                @memcpy(datagram.data[0..bytes.len], bytes);
                const decoded = packet.deserialize(opts, bytes) catch unreachable;
                if (decoded == .Payload) {
                    const capture: Capture = .{ .source = self.index, .destination = index, .header = decoded.Payload.header, .size = bytes.len };
                    if (!network.captures.pushBack(capture)) unreachable;
                    if (matches(network.drop, capture)) {
                        network.drop = null;
                        return;
                    }
                    if (matches(network.delay, capture)) {
                        network.delay = null;
                        network.delayed = .{ .destination = index, .datagram = datagram };
                        return;
                    }
                    if (matches(network.duplicate, capture)) {
                        network.duplicate = null;
                        if (!network.queues[index].pushBack(datagram)) unreachable;
                    }
                }
                if (!network.queues[index].pushBack(datagram)) unreachable;
            }
        };
    };
}
