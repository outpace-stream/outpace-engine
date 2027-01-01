//! The same fixed remux command is used by startup probes and live children.

use media::audio::TransportLayout;
use std::path::PathBuf;
use std::process::Stdio;
use tokio::process::Command;

#[derive(Clone, Debug)]
pub struct PreparedNormalizer {
    pub executable: PathBuf,
}

/// All values derived from media are numeric, validated transport fields. No shell,
/// URLs, arbitrary arguments, descriptors or source metadata reach the command.
pub fn build_command(prepared: &PreparedNormalizer, layout: &TransportLayout) -> Command {
    let mut command = Command::new(&prepared.executable);
    command.args([
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-copyts",
        "-protocol_whitelist",
        "pipe",
        "-f",
        "mpegts",
        "-probesize",
        "1048576",
        "-analyzeduration",
        "1000000",
        "-i",
        "pipe:0",
        "-map",
    ]);
    command.arg(format!("0:i:{}", layout.video_pid));
    command.arg("-map").arg(format!(
        "0:i:{}",
        layout.audio.as_ref().map_or(0, |a| a.pid)
    ));
    command.args([
        "-c:v",
        "copy",
        "-c:a",
        "aac",
        "-profile:a",
        "aac_low",
        "-ac",
        "2",
        "-ar",
        "48000",
        "-b:a",
        "128k",
        "-sn",
        "-dn",
        "-map_metadata",
        "-1",
        "-map_chapters",
        "-1",
        "-streamid",
        "0:256",
        "-streamid",
        "1:257",
        "-mpegts_pmt_start_pid",
        "4096",
        "-mpegts_service_id",
    ]);
    command.arg(layout.program_id.to_string());
    command
        .arg("-mpegts_transport_stream_id")
        .arg(layout.transport_stream_id.to_string());
    command.args([
        "-mpegts_flags",
        "+resend_headers+pat_pmt_at_frames",
        "-mpegts_copyts",
        "1",
        "-avoid_negative_ts",
        "disabled",
        "-fps_mode",
        "passthrough",
        "-f",
        "mpegts",
        "pipe:1",
    ]);
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}
