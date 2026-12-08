use super::{checked_end, Crc32, Code, Fault, Frame, FrameHeader, FrameKind, Result, FRAME_HEADER};

/// Why a completed frame was not retained as a full payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameSkip {
    /// The frame is outside the requested window; its body was never needed.
    Window,
    /// The payload exceeds the configured frame buffer quota. The group
    /// prefix stays available and the remaining body is streamed past,
    /// while its CRC is still verified so content damage stays distinct
    /// from a mere quota overrun.
    Oversize { checksum_ok: bool },
}

/// What happened to the bytes of a decoded frame.
#[derive(Debug)]
pub enum FrameDelivery {
    /// Full frame retained in the configured payload buffer.
    Kept(Frame),
    /// Frame body discarded; the returned frame only carries the group
    /// prefix needed to identify the original row interval.
    Skipped { frame: Frame, reason: FrameSkip },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Decision {
    NeedPrefix,
    Keep,
    SkipWindow,
    DrainOversize,
}

#[derive(Debug)]
pub struct FrameDecoder {
    max_bytes: usize,
    /// Whether an over-quota group frame may be drained and reported
    /// instead of aborting the stream with a terminal limit fault.
    recover_oversize: bool,
    fixed: [u8; FRAME_HEADER],
    fixed_len: usize,
    header: Option<FrameHeader>,
    received: usize,
    payload: Vec<u8>,
    decision: Decision,
    /// Running payload CRC while an oversize frame body is drained.
    body_crc: Option<Crc32>,
    peak: usize,
    failed: bool,
}

impl FrameDecoder {
    pub fn new(max_bytes: usize) -> Self {
        Self::with_oversize_recovery(max_bytes, false)
    }

    pub fn with_oversize_recovery(max_bytes: usize, recover_oversize: bool) -> Self {
        Self {
            max_bytes,
            recover_oversize,
            fixed: [0; FRAME_HEADER],
            fixed_len: 0,
            header: None,
            received: 0,
            payload: Vec::new(),
            decision: Decision::NeedPrefix,
            body_crc: None,
            peak: 0,
            failed: false,
        }
    }

    pub fn is_between_frames(&self) -> bool {
        self.fixed_len == 0
    }

    pub fn buffered_bytes(&self) -> usize {
        self.fixed_len + self.payload.len()
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak
    }

    pub fn push(&mut self, input: &mut &[u8], position: &mut u64) -> Result<Option<Frame>> {
        Ok(self.advance(input, position, None, |_, _| Ok(true))?
            .map(|delivery| match delivery {
                FrameDelivery::Kept(frame) => frame,
                FrameDelivery::Skipped { .. } => {
                    unreachable!("plain push never skips frames")
                }
            }))
    }

    // The selector only runs for Group frames. Rejected payloads retain the
    // prefix and consume the rest without allocating a body. Over-quota
    // frames follow the same bounded path when recovery is enabled, while
    // their payload CRC is verified during the drain.
    pub fn push_selective(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: usize,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<FrameDelivery>> {
        self.advance(input, position, Some(group_prefix), decide)
    }

    fn advance(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: Option<usize>,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<FrameDelivery>> {
        if self.failed {
            return Err(Fault::new(Code::State, *position, "frame decoder requires fresh input"));
        }
        let result = self.next(input, position, group_prefix, decide);
        if result.is_err() {
            self.failed = true;
        }
        self.peak = self.peak.max(self.buffered_bytes());
        result
    }

    fn next(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        group_prefix: Option<usize>,
        decide: impl FnOnce(FrameHeader, &[u8]) -> Result<bool>,
    ) -> Result<Option<FrameDelivery>> {
        if self.header.is_none() {
            self.take_header(input, position)?;
        }
        let Some(header) = self.header else {
            return Ok(None);
        };
        if self.decision == Decision::NeedPrefix {
            let keep = match group_prefix {
                Some(length) if header.kind == FrameKind::Group => {
                    if length > header.length {
                        return Err(Fault::new(Code::Truncated, header.end, "group prefix is truncated"));
                    }
                    self.read_payload(input, position, length, true)?;
                    if self.received < length {
                        return Ok(None);
                    }
                    decide(header, &self.payload)?
                }
                _ => true,
            };
            self.decision = if keep {
                self.choose_kept(header)?
            } else {
                Decision::SkipWindow
            };
        }
        match self.decision {
            Decision::Keep => {
                self.read_payload(input, position, header.length, true)?;
                if self.received < header.length {
                    return Ok(None);
                }
            }
            Decision::SkipWindow | Decision::DrainOversize => {
                let oversize = self.decision == Decision::DrainOversize;
                self.drain_payload(input, position, header.length, oversize)?;
                if self.received < header.length {
                    return Ok(None);
                }
            }
            Decision::NeedPrefix => unreachable!("decision resolved above"),
        }
        let delivery = self.complete_frame(header);
        self.reset_frame();
        Ok(Some(delivery))
    }

    /// Decide whether a selected frame fits the configured payload quota.
    /// An over-quota group enters the bounded drain path only when recovery
    /// is enabled; every other frame (including the schema) stays terminal.
    fn choose_kept(&mut self, header: FrameHeader) -> Result<Decision> {
        if header.length <= self.max_bytes {
            self.payload.try_reserve_exact(header.length - self.payload.len())
                .map_err(|_| Fault::new(
                    Code::Limit,
                    header.offset + 4,
                    "frame allocation unavailable",
                ))?;
            return Ok(Decision::Keep);
        }
        if self.recover_oversize && header.kind == FrameKind::Group {
            // The retained prefix is already in the buffer; the CRC starts
            // from it so the complete declared payload is still verified.
            self.body_crc = Some(Crc32::new().feed(&self.payload));
            return Ok(Decision::DrainOversize);
        }
        header.enforce(self.max_bytes)?;
        unreachable!("enforce rejects every length above the quota")
    }

    fn drain_payload(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        target: usize,
        checksum: bool,
    ) -> Result<()> {
        let length = input.len().min(target.saturating_sub(self.received));
        if checksum {
            if let Some(crc) = self.body_crc.take() {
                self.body_crc = Some(crc.feed(&input[..length]));
            }
        }
        self.received += length;
        advance(input, position, length)
    }

    fn complete_frame(&mut self, header: FrameHeader) -> FrameDelivery {
        let frame = Frame {
            header,
            payload: std::mem::take(&mut self.payload),
        };
        match self.decision {
            Decision::Keep => FrameDelivery::Kept(frame),
            Decision::SkipWindow => FrameDelivery::Skipped { frame, reason: FrameSkip::Window },
            Decision::DrainOversize => {
                let checksum_ok = self
                    .body_crc
                    .take()
                    .expect("oversize drain tracks a payload CRC")
                    .finish() == header.checksum;
                FrameDelivery::Skipped {
                    frame,
                    reason: FrameSkip::Oversize { checksum_ok },
                }
            }
            Decision::NeedPrefix => unreachable!("frame cannot complete without a decision"),
        }
    }

    fn reset_frame(&mut self) {
        self.peak = self.peak.max(self.buffered_bytes());
        self.received = 0;
        self.fixed_len = 0;
        self.header = None;
        self.decision = Decision::NeedPrefix;
        self.body_crc = None;
    }

    fn take_header(&mut self, input: &mut &[u8], position: &mut u64) -> Result<()> {
        let length = input.len().min(FRAME_HEADER - self.fixed_len);
        let end = self.fixed_len + length;
        self.fixed[self.fixed_len..end].copy_from_slice(&input[..length]);
        self.fixed_len = end;
        advance(input, position, length)?;
        if end == FRAME_HEADER {
            let offset = *position - FRAME_HEADER as u64;
            self.header = Some(FrameHeader::parse(&self.fixed, offset)?);
        }
        Ok(())
    }

    fn read_payload(
        &mut self,
        input: &mut &[u8],
        position: &mut u64,
        target: usize,
        keep: bool,
    ) -> Result<()> {
        let length = input.len().min(target.saturating_sub(self.received));
        if keep {
            self.payload.try_reserve_exact(length)
                .map_err(|_| Fault::new(Code::Limit, *position, "could not reserve span buffer"))?;
            self.payload.extend_from_slice(&input[..length]);
        }
        self.received += length;
        advance(input, position, length)
    }
}

fn advance(input: &mut &[u8], position: &mut u64, used: usize) -> Result<()> {
    *input = &input[used..];
    *position = checked_end(*position, used)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::make_header;

    fn group_frame(payload: &[u8], offset: u64) -> Vec<u8> {
        let header = make_header(FrameKind::Group, payload, offset).unwrap();
        let mut bytes = Vec::with_capacity(FRAME_HEADER + payload.len());
        bytes.extend_from_slice(&header);
        bytes.extend_from_slice(payload);
        bytes
    }

    fn feed(mut decoder: FrameDecoder, bytes: &[u8], chunk: usize) -> Result<(Vec<FrameDelivery>, FrameDecoder)> {
        let mut position = 0u64;
        let mut out = Vec::new();
        for part in bytes.chunks(chunk.max(1)) {
            let mut input = part;
            while let Some(delivery) =
                decoder.push_selective(&mut input, &mut position, 0, |_, _| Ok(true))?
            {
                out.push(delivery);
            }
        }
        Ok((out, decoder))
    }

    #[test]
    fn oversize_frame_drains_within_quota_and_reports_clean_checksum() {
        let body = vec![7u8; 40];
        let bytes = group_frame(&body, 0);
        let quota = 16usize;
        for chunk in [1usize, 3, 16, 64] {
            let decoder = FrameDecoder::with_oversize_recovery(quota, true);
            let (delivered, decoder) = feed(decoder, &bytes, chunk).unwrap();
            assert_eq!(delivered.len(), 1, "chunk {chunk}");
            let FrameDelivery::Skipped { reason: FrameSkip::Oversize { checksum_ok }, .. } = &delivered[0] else {
                panic!("chunk {chunk}: expected an oversize skip");
            };
            assert!(checksum_ok, "chunk {chunk}");
            assert!(decoder.peak_bytes() <= quota + FRAME_HEADER, "chunk {chunk} peak");
        }
    }

    #[test]
    fn oversize_frame_with_bad_body_reports_failed_checksum() {
        let mut bytes = group_frame(&vec![7u8; 40], 0);
        // Corrupt the last payload byte without touching the trusted header.
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        let decoder = FrameDecoder::with_oversize_recovery(16, true);
        let (delivered, _) = feed(decoder, &bytes, 5).unwrap();
        let FrameDelivery::Skipped { reason: FrameSkip::Oversize { checksum_ok }, .. } = &delivered[0] else {
            panic!("expected an oversize skip");
        };
        assert!(!checksum_ok);
    }

    #[test]
    fn recovery_disabled_keeps_oversize_terminal() {
        let bytes = group_frame(&vec![7u8; 40], 0);
        let decoder = FrameDecoder::with_oversize_recovery(16, false);
        let fault = feed(decoder, &bytes, 7).unwrap_err();
        assert_eq!(fault.code, Code::Limit);
    }

    #[test]
    fn a_fitting_frame_is_kept_even_when_recovery_is_enabled() {
        let body = vec![3u8; 10];
        let bytes = group_frame(&body, 0);
        let decoder = FrameDecoder::with_oversize_recovery(64, true);
        let (delivered, _) = feed(decoder, &bytes, 4).unwrap();
        assert!(matches!(delivered.as_slice(), [FrameDelivery::Kept(_)]));
    }
}
