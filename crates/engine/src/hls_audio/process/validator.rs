//! Packet-level validation shared by startup smoke checks and live delivery.

use super::{AcceptedBatch, HlsFailure, TS};
use media::audio::{AudioCodec, LayoutDecision, LiveAudioSelection, TransportLayout};
use media::mpegts::{mpeg_crc32, ts_pid, VideoAccessPointState};

/// Raw output must obey the strict selector and the exact remux contract. No
/// malformed PSI is allowed to hide behind the selector's preserve-last-good rule.
pub(super) struct OutputValidator {
    source: TransportLayout,
    selector: LiveAudioSelection,
    access: VideoAccessPointState,
    pat: Option<[u8; TS]>,
    pmt: Option<[u8; TS]>,
    pub(super) opened: bool,
}
impl OutputValidator {
    pub(super) fn new(source: TransportLayout) -> Self {
        let mut access = VideoAccessPointState::new();
        access.enable_mpeg2();
        Self {
            source,
            selector: LiveAudioSelection::default(),
            access,
            pat: None,
            pmt: None,
            opened: false,
        }
    }
    pub(super) fn packet_batch(&mut self, packet: &[u8; TS]) -> Result<AcceptedBatch, HlsFailure> {
        let mut batch = AcceptedBatch {
            packets: [[0; TS]; 3],
            len: 0,
        };
        let mut overflow = false;
        self.packet(packet, |bytes| {
            if let Some(slot) = batch.packets.get_mut(batch.len) {
                slot.copy_from_slice(bytes);
                batch.len += 1;
            } else {
                overflow = true;
            }
        })?;
        if overflow {
            return Err(HlsFailure::OutputInvalid);
        }
        Ok(batch)
    }
    pub(super) fn packet(
        &mut self,
        packet: &[u8; TS],
        mut feed: impl FnMut(&[u8]),
    ) -> Result<(), HlsFailure> {
        let invalid = HlsFailure::OutputInvalid;
        if packet[0] != 0x47
            || packet[1] & 0x80 != 0
            || packet[3] & 0xc0 != 0
            || packet[3] & 0x30 == 0
        {
            return Err(invalid);
        }
        if packet[3] & 0x20 != 0 && (packet[4] > 183 || (packet[3] & 0x10 != 0 && packet[4] > 182))
        {
            return Err(invalid);
        }
        let pid = ts_pid(packet);
        if packet[3] & 0x20 != 0
            && packet[4] > 0
            && packet[5] & 0x10 != 0
            && (packet[4] < 7 || pid != 256)
        {
            return Err(invalid);
        }
        if !matches!(pid, 0 | 17 | 256 | 257 | 4096 | 8191) {
            return Err(invalid);
        }
        if pid == 0 {
            let s = output_section(packet, 0)?;
            if s.len() != 16
                || u16::from_be_bytes([s[3], s[4]]) != self.source.transport_stream_id
                || u16::from_be_bytes([s[8], s[9]]) != self.source.program_id
                || (((s[10] & 31) as u16) << 8 | s[11] as u16) != 4096
            {
                return Err(invalid);
            }
            self.pat = Some(*packet);
        } else if pid == 4096 {
            if self.pat.is_none() {
                return Err(invalid);
            }
            let s = output_section(packet, 2)?;
            if s.len() < 26
                || u16::from_be_bytes([s[3], s[4]]) != self.source.program_id
                || (((s[8] & 31) as u16) << 8 | s[9] as u16) != 256
            {
                return Err(invalid);
            }
            let info = (((s[10] & 15) as usize) << 8) | s[11] as usize;
            let mut offset = 12 + info;
            let end = s.len() - 4;
            let mut video = false;
            let mut audio = false;
            while offset < end {
                let h = s
                    .get(offset..offset + 5)
                    .filter(|_| offset + 5 <= end)
                    .ok_or(invalid)?;
                let pid = (((h[1] & 31) as u16) << 8) | h[2] as u16;
                let len = (((h[3] & 15) as usize) << 8) | h[4] as usize;
                match (h[0], pid) {
                    (ty, 256) if ty == self.source.video_type && !video => video = true,
                    (0x0f, 257) if len == 0 && !audio => audio = true,
                    _ => return Err(invalid),
                }
                offset += 5 + len;
                if offset > end {
                    return Err(invalid);
                }
            }
            if offset != end || !video || !audio {
                return Err(invalid);
            }
            self.pmt = Some(*packet);
        }
        self.selector.observe(*packet);
        if pid == 4096 {
            match self.selector.layout() {
                LayoutDecision::Supported(l)
                    if l.program_id == self.source.program_id
                        && l.transport_stream_id == self.source.transport_stream_id
                        && l.pmt_pid == 4096
                        && l.video_pid == 256
                        && l.pcr_pid == 256
                        && l.video_type == self.source.video_type
                        && l.audio
                            .as_ref()
                            .is_some_and(|a| a.pid == 257 && a.codec == AudioCodec::AdtsAac) => {}
                _ => return Err(invalid),
            }
        }
        let opening = self.access.observe(packet);
        if !self.opened {
            if !opening || self.pat.is_none() || self.pmt.is_none() {
                return Ok(());
            }
            feed(self.pat.as_ref().unwrap());
            feed(self.pmt.as_ref().unwrap());
            self.opened = true;
        }
        // Suppress mux SDT; the packager synthesizes the session service metadata.
        if pid != 17 {
            feed(packet);
        }
        Ok(())
    }
}

pub(super) fn output_section(packet: &[u8; TS], id: u8) -> Result<&[u8], HlsFailure> {
    let invalid = HlsFailure::OutputInvalid;
    if packet[1] & 0x40 == 0 || packet[3] & 0x10 == 0 {
        return Err(invalid);
    }
    let payload = if packet[3] & 0x20 != 0 {
        5 + packet[4] as usize
    } else {
        4
    };
    let pointer = *packet.get(payload).ok_or(invalid)? as usize;
    let offset = payload + 1 + pointer;
    let h = packet.get(offset..offset + 8).ok_or(invalid)?;
    if h[0] != id || h[1] & 0xf0 != 0xb0 || h[5] & 1 == 0 || h[6] != 0 || h[7] != 0 {
        return Err(invalid);
    }
    let len = 3 + (((h[1] & 15) as usize) << 8 | h[2] as usize);
    let s = packet
        .get(offset..offset + len)
        .filter(|s| s.len() >= 12)
        .ok_or(invalid)?;
    if mpeg_crc32(s) != 0 {
        return Err(invalid);
    }
    Ok(s)
}
