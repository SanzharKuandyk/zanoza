const root = @import("../root.zig");
const packet = @import("../packet.zig");
const send = @import("../send_state.zig");

pub const Cursor = struct {
    index: usize = 0,
    continuing: bool = false,
};

pub const Channel = struct { deficit: usize = 0 };

pub const Peer = struct {
    deficit: usize = 0,
    channel_cursor: Cursor = .{},
};

pub fn largestPacket(comptime opts: root.Options) usize {
    var largest: usize = packet.PAYLOAD_HEADER_SIZE;
    for (opts.channels) |config| {
        const maximum = @import("../channel.zig").messageLimit(config, opts.max_payload_size);
        if (config.frag_config) |frag| {
            if (frag.policy == .always or maximum > opts.max_payload_size) {
                largest = @max(largest, packet.FRAGMENTED_PAYLOAD_HEADER_SIZE + @min(maximum, frag.fragment_size));
            }
            if (frag.policy == .always) continue;
        }
        largest = @max(largest, packet.PAYLOAD_HEADER_SIZE + @min(maximum, opts.max_payload_size));
    }
    return largest;
}

/// Keep unfinished turns across ticks. Credit is granted once per round.
pub fn run(comptime opts: root.Options, transport: anytype, cursor: *Cursor, peer_count: usize, now: u64, scratch: []u8) void {
    const quantum = comptime largestPacket(opts);
    var remaining = opts.send_bytes_per_tick;
    var missed: usize = 0;
    while (missed < peer_count and remaining >= packet.PAYLOAD_HEADER_SIZE) {
        const index = cursor.index % peer_count;
        const peer = transport.schedulingPeer(index) orelse {
            cursor.* = .{ .index = index + 1 };
            missed += 1;
            continue;
        };
        if (!cursor.continuing) {
            peer.deficit = @min(opts.send_bytes_per_tick, peer.deficit +| quantum);
            cursor.continuing = true;
        }

        const result = schedulePeer(opts, transport, index, peer, now, scratch, &remaining);
        if (result.sent) missed = 0 else missed += 1;
        if (!result.eligible) peer.deficit = 0;
        if (result.tick_limited) return;
        cursor.* = .{ .index = index + 1 };
    }
}

const Result = struct { eligible: bool = false, sent: bool = false, tick_limited: bool = false };

fn schedulePeer(comptime opts: root.Options, transport: anytype, peer_index: usize, peer: *Peer, now: u64, scratch: []u8, remaining: *usize) Result {
    const quantum = comptime largestPacket(opts);
    const cursor = &peer.channel_cursor;
    var result: Result = .{};
    var missed: usize = 0;
    while (missed < opts.channels.len) {
        const index = cursor.index % opts.channels.len;
        const channel = transport.schedulingChannel(peer_index, index);
        if (!cursor.continuing) {
            channel.deficit = @min(opts.send_bytes_per_tick, channel.deficit +| quantum);
            cursor.continuing = true;
        }
        if (transport.peekTransmission(peer_index, index, now)) |candidate| {
            result.eligible = true;
            const size = candidate.wireSize();
            if (size <= channel.deficit and size <= peer.deficit) {
                if (size > remaining.*) {
                    result.tick_limited = true;
                    return result;
                }
                transport.transmit(peer_index, index, candidate, now, scratch);
                channel.deficit -= size;
                peer.deficit -= size;
                remaining.* -= size;
                result.sent = true;
                missed = 0;
                continue;
            }
            // Keep this channel at the head of the next peer turn when peer credit ran out.
            if (size <= channel.deficit) return result;
        } else {
            channel.deficit = 0;
        }
        cursor.* = .{ .index = index + 1 };
        missed += 1;
    }
    return result;
}

pub fn writeData(comptime opts: root.Options, candidate: send.Candidate, scratch: []u8) []const u8 {
    return packet.serializePayload(opts, candidate.header, candidate.data, scratch) catch unreachable;
}
