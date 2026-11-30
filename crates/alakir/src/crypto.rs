use std::fs;
use std::io;
use std::path::Path;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};

use crate::tls::write_secret_file;

/// 256-bit cluster-wide AEAD key for encrypting secrets and TLS private keys at rest in Raft.
#[derive(Clone)]
pub struct SecretKey([u8; 32]);

impl SecretKey {
    pub fn generate() -> io::Result<Self> {
        let mut raw = [0u8; 32];
        getrandom::getrandom(&mut raw).map_err(|e| io::Error::other(e.to_string()))?;
        Ok(Self(raw))
    }

    pub fn to_b64(&self) -> String {
        STANDARD.encode(self.0)
    }

    pub fn from_b64(b64: &str) -> io::Result<Self> {
        let bytes = STANDARD
            .decode(b64.trim())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let arr: [u8; 32] = bytes
            .try_into()
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "expected 32-byte key"))?;
        Ok(Self(arr))
    }

    pub fn save_to_dir(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir_all(dir)?;
        write_secret_file(&dir.join("secrets.key"), self.to_b64().as_bytes())
    }

    pub fn load_from_dir(dir: &Path) -> io::Result<Self> {
        let b64 = fs::read_to_string(dir.join("secrets.key"))?;
        Self::from_b64(&b64)
    }

    /// Encrypt `plaintext` with AES-256-GCM; output is `12-byte nonce || ciphertext || 16-byte tag`.
    pub fn encrypt(&self, aad: &[u8], plaintext: &[u8]) -> io::Result<Vec<u8>> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        getrandom::getrandom(&mut nonce_bytes).map_err(|e| io::Error::other(e.to_string()))?;

        let unbound = UnboundKey::new(&AES_256_GCM, &self.0)
            .map_err(|_| io::Error::other("aead key init"))?;
        let key = LessSafeKey::new(unbound);

        let mut in_out = plaintext.to_vec();
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::from(aad),
            &mut in_out,
        )
        .map_err(|_| io::Error::other("aead seal failed"))?;

        let mut out = Vec::with_capacity(NONCE_LEN + in_out.len());
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&in_out);
        Ok(out)
    }

    /// Decrypt `nonce || ciphertext || tag` authenticated with `aad`.
    pub fn decrypt(&self, aad: &[u8], blob: &[u8]) -> io::Result<Vec<u8>> {
        if blob.len() < NONCE_LEN + AES_256_GCM.tag_len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "ciphertext too short",
            ));
        }
        let nonce_bytes: [u8; NONCE_LEN] = blob[..NONCE_LEN].try_into().unwrap();
        let mut buf = blob[NONCE_LEN..].to_vec();

        let unbound = UnboundKey::new(&AES_256_GCM, &self.0)
            .map_err(|_| io::Error::other("aead key init"))?;
        let key = LessSafeKey::new(unbound);

        let plain = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce_bytes),
                Aad::from(aad),
                &mut buf,
            )
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "aead decrypt failed"))?;
        Ok(plain.to_vec())
    }
}
