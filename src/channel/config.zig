pub const ChannelKind = enum {
    Unreliable,
    UnreliableLatest,
    ReliableOrdered,
    ReliableUnordered,
};

pub const FragmentationPolicy = enum {
    /// Always fragment messages even if they fit in one packet.
    always,
    /// Fragment only when the message exceeds `Options.max_payload_size`.
    when_needed,
};

/// Fragmentation configuration for a channel.
/// UnreliableLatest channels do not support fragmentation.
pub const FragConfig = struct {
    policy: FragmentationPolicy,
    /// Maximum user-data bytes per fragment, at most Options.max_payload_size.
    fragment_size: usize,
    /// Concurrent fragment reassembly slots on the receive side.
    assembly_slots: usize,
};

/// Per-channel configuration. Use as elements of `Options.channels`.
pub const ChannelConfig = struct {
    kind: ChannelKind,
    /// Maximum queued outgoing whole messages (power of two).
    send_queue: usize = 64,
    /// Maximum in-flight unacknowledged packets (ReliableOrdered / ReliableUnordered).
    send_window: usize = 64,
    /// Future-packet buffer depth (ReliableOrdered, 0 = disabled) or dedup window (ReliableUnordered).
    recv_window: usize = 64,
    fragment: ?FragConfig = null,
};
