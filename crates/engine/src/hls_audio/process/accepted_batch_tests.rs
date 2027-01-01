use super::validator::OutputValidator;
use super::*;

fn validator() -> OutputValidator {
    OutputValidator::new(TransportLayout {
        transport_stream_id: 7,
        program_id: 9,
        pmt_pid: 100,
        pcr_pid: 513,
        video_pid: 512,
        video_type: 0x1b,
        audio: Some(media::audio::SelectedAudio {
            pid: 513,
            codec: AudioCodec::Ac3,
        }),
        semantic_identity: vec![],
    })
}

#[test]
fn accepted_batch_waits_for_opening_then_preserves_exact_table_order() {
    let tables = test_fixtures::ready_output_fixture(0);
    let packets = tables.as_slice().as_chunks::<TS>().0;
    let video = test_fixtures::video_access_packet(256);
    let mut validator = validator();
    assert_eq!(validator.packet_batch(&video).unwrap().iter().count(), 0);
    assert_eq!(
        validator.packet_batch(&packets[0]).unwrap().iter().count(),
        0
    );
    assert_eq!(
        validator.packet_batch(&packets[1]).unwrap().iter().count(),
        0
    );
    let opening = validator.packet_batch(&video).unwrap();
    assert_eq!(
        opening.iter().copied().collect::<Vec<_>>(),
        vec![packets[0], packets[1], video]
    );
    let next = validator.packet_batch(&video).unwrap();
    assert_eq!(next.iter().copied().collect::<Vec<_>>(), vec![video]);
}

#[test]
fn accepted_batch_rejects_malformed_output_without_a_partial_publication() {
    let tables = test_fixtures::ready_output_fixture(0);
    let packets = tables.as_slice().as_chunks::<TS>().0;
    let mut validator = validator();
    validator.packet_batch(&packets[0]).unwrap();
    let mut bad = packets[1];
    bad[15] ^= 1;
    assert!(matches!(
        validator.packet_batch(&bad),
        Err(HlsFailure::OutputInvalid)
    ));
    let mut invalid_sync = test_fixtures::video_access_packet(256);
    invalid_sync[0] = 0;
    assert!(matches!(
        validator.packet_batch(&invalid_sync),
        Err(HlsFailure::OutputInvalid)
    ));
}
