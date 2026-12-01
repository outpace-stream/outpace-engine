//! Shared `AceStreamTransport` wrapper for integration tests, included with `#[path]` so test
//! binaries that do not need it carry no unused code.

use cbc::cipher::{block_padding::Pkcs7, BlockModeEncrypt, KeyIvInit};

/// Wrap raw bencode into an `AceStreamTransport` file under the global key/IV.
pub fn make_transport(plaintext: &[u8]) -> Vec<u8> {
    type Enc = cbc::Encryptor<aes::Aes128>;
    let body = Enc::new_from_slices(
        &ace_wire::transport::TRANSPORT_KEY,
        &ace_wire::transport::TRANSPORT_IV,
    )
    .unwrap()
    .encrypt_padded_vec::<Pkcs7>(plaintext);
    let mut out = b"AceStreamTransport\x00\x02".to_vec();
    out.extend_from_slice(&body);
    out
}
