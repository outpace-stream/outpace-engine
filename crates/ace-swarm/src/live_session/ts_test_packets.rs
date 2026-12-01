//! Synthetic MPEG-TS packet builders shared by the live-session output tests.
//! PSI sections carry zeroed CRC32 placeholders, so these packets are not
//! CRC-valid.

const TS_PACKET_LEN: usize = 188;
const TS_SYNC: u8 = 0x47;
pub(in crate::live_session) fn ts(pid: u16, pusi: bool, rai: bool, payload: &[u8]) -> Vec<u8> {
    let mut p = vec![0xFFu8; TS_PACKET_LEN];
    p[0] = TS_SYNC;
    p[1] = ((pid >> 8) as u8 & 0x1F) | if pusi { 0x40 } else { 0 };
    p[2] = (pid & 0xFF) as u8;
    let payload_start = if rai {
        // adaptation field (1 byte length + 1 flags byte) + payload, AFC = 11
        p[3] = 0x30;
        p[4] = 1; // adaptation_field_length = just the flags byte
        p[5] = 0x40; // random_access_indicator
        6
    } else {
        p[3] = 0x10; // AFC = 01, payload only
        4
    };
    let n = payload.len().min(TS_PACKET_LEN - payload_start);
    p[payload_start..payload_start + n].copy_from_slice(&payload[..n]);
    p
}
fn psi(pid: u16, section: &[u8]) -> Vec<u8> {
    let mut payload = vec![0u8]; // pointer_field = 0
    payload.extend_from_slice(section);
    ts(pid, true, false, &payload)
}
pub(in crate::live_session) fn pat(pmt_pid: u16) -> Vec<u8> {
    // section after table_id: tsid(2) + flags(1) + sec#(1) + last#(1) + 1 program(4) + crc(4)
    let section_length = 5 + 4 + 4;
    let mut s = vec![0x00u8]; // table_id = PAT
    s.push(0xB0 | ((section_length >> 8) as u8 & 0x0F));
    s.push((section_length & 0xFF) as u8);
    s.extend_from_slice(&[0x00, 0x01]); // transport_stream_id
    s.push(0xC1); // version 0, current
    s.push(0x00); // section_number
    s.push(0x00); // last_section_number
    s.extend_from_slice(&[0x00, 0x01]); // program_number = 1
    s.extend_from_slice(&[0xE0 | ((pmt_pid >> 8) as u8 & 0x1F), (pmt_pid & 0xFF) as u8]);
    s.extend_from_slice(&[0, 0, 0, 0]); // CRC32 placeholder
    psi(0, &s)
}
pub(in crate::live_session) fn pmt(pmt_pid: u16, video_pid: u16) -> Vec<u8> {
    pmt_codec(pmt_pid, video_pid, 0x1B) // H.264
}
fn pmt_codec(pmt_pid: u16, video_pid: u16, stream_type: u8) -> Vec<u8> {
    // after table_id: prog#(2)+flags(1)+sec#(1)+last#(1)+pcrpid(2)+pinfolen(2)+stream(5)+crc(4)
    let section_length = 5 + 4 + 5 + 4;
    let mut s = vec![0x02u8]; // table_id = PMT
    s.push(0xB0 | ((section_length >> 8) as u8 & 0x0F));
    s.push((section_length & 0xFF) as u8);
    s.extend_from_slice(&[0x00, 0x01]); // program_number
    s.push(0xC1); // version 0, current
    s.push(0x00); // section_number
    s.push(0x00); // last_section_number
    s.extend_from_slice(&[
        0xE0 | ((video_pid >> 8) as u8 & 0x1F),
        (video_pid & 0xFF) as u8,
    ]); // PCR_PID = video
    s.extend_from_slice(&[0xF0, 0x00]); // program_info_length = 0
    s.push(stream_type);
    s.extend_from_slice(&[
        0xE0 | ((video_pid >> 8) as u8 & 0x1F),
        (video_pid & 0xFF) as u8,
    ]);
    s.extend_from_slice(&[0xF0, 0x00]); // ES_info_length = 0
    s.extend_from_slice(&[0, 0, 0, 0]); // CRC32 placeholder
    psi(pmt_pid, &s)
}
pub(in crate::live_session) fn pes_nal(nal: &[u8]) -> Vec<u8> {
    let mut pes = vec![0x00, 0x00, 0x01, 0xE0, 0x00, 0x00, 0x80, 0x00, 0x00];
    pes.extend_from_slice(&[0x00, 0x00, 0x01]);
    pes.extend_from_slice(nal);
    pes
}
