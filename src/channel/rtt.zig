/// Per-connection smoothed RTT state for adaptive retransmission.
pub const RttState = struct {
    srtt: u64 = 0,
    initialized: bool = false,

    /// Feed an RTT sample (now - sent_at) from an ACK.
    pub fn update(self: *RttState, rtt_sample: u64) void {
        if (!self.initialized) {
            self.srtt = rtt_sample;
            self.initialized = true;
        } else {
            // EWMA: srtt = srtt * 7/8 + sample * 1/8
            self.srtt = (self.srtt * 7 + rtt_sample) / 8;
        }
    }

    /// Compute retransmission timeout: max(srtt * 2, min_rto).
    pub fn rto(self: *const RttState, min_rto: u64) u64 {
        if (!self.initialized) return min_rto;
        return @max(self.srtt * 2, min_rto);
    }
};
