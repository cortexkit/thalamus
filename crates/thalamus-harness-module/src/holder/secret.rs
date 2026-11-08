//! The control secret, `<module data>/holders/<host id>.secret`.
//!
//! The holder creates it when it starts, readable by this user alone, and a module instance
//! reads it to answer the holder's challenge on the control protocol. A process that can read
//! the module's data folder can already read every store and token there, so the secret adds
//! no new exposure; it keeps every other local user, and anything that only reaches the
//! loopback port, from commanding the holder.
//!
//! The answer to a challenge is HMAC-SHA256 keyed by the secret over the holder's one-time
//! nonce, so the secret itself never crosses the connection and an answer can't be replayed
//! on another connection.

use sha2::{Digest, Sha256};
use std::io;
use std::path::Path;

/// Create a new secret at `path`, owner-only, written under a temporary name and renamed into
/// place, and answer it.
pub fn create(path: &Path) -> io::Result<String> {
    let secret = random_hex(32);
    super::record::write_private_atomically(path, secret.as_bytes())?;
    Ok(secret)
}

/// The secret at `path`.
pub fn read(path: &Path) -> io::Result<String> {
    let text = std::fs::read_to_string(path)?;
    let secret = text.trim();
    if secret.len() != 64 || !secret.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the holder secret is malformed",
        ));
    }
    Ok(secret.to_owned())
}

/// `bytes` random bytes from the system's generator, as lowercase hex.
pub fn random_hex(bytes: usize) -> String {
    use rand::RngCore;
    let mut buffer = vec![0u8; bytes];
    rand::rngs::OsRng.fill_bytes(&mut buffer);
    hex(&buffer)
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// HMAC-SHA256 (RFC 2104) of `message` under `key`.
fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    const BLOCK: usize = 64;
    let mut block = [0u8; BLOCK];
    if key.len() > BLOCK {
        block[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = Sha256::new();
    inner.update(block.map(|b| b ^ 0x36));
    inner.update(message);
    let mut outer = Sha256::new();
    outer.update(block.map(|b| b ^ 0x5c));
    outer.update(inner.finalize());
    outer.finalize().into()
}

/// The answer to the challenge `nonce` under `secret`.
pub fn proof(secret: &str, nonce: &str) -> String {
    hex(&hmac_sha256(
        secret.as_bytes(),
        format!("thalamus-holder-proof\n{nonce}").as_bytes(),
    ))
}

/// Whether `answer` proves `secret` for `nonce`, compared in constant time.
pub fn verify(secret: &str, nonce: &str, answer: &str) -> bool {
    let expected = proof(secret, nonce);
    expected.len() == answer.len()
        && expected
            .bytes()
            .zip(answer.bytes())
            .fold(0u8, |diff, (a, b)| diff | (a ^ b))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 4231 test case 2, so the hand-written HMAC is the standard one.
    #[test]
    fn hmac_matches_the_rfc_4231_vector() {
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn a_secret_is_private_and_proves_only_its_own_challenge() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("host.secret");
        let secret = create(&path).unwrap();
        assert_eq!(read(&path).unwrap(), secret);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let answer = proof(&secret, "nonce-1");
        assert!(verify(&secret, "nonce-1", &answer));
        assert!(!verify(&secret, "nonce-2", &answer));
        assert!(!verify(&random_hex(32), "nonce-1", &answer));
        assert!(!verify(&secret, "nonce-1", &answer[1..]));
    }
}
