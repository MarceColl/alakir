//! Pure, zero-dependency Nix Binary Cache protocol types, `.narinfo` parser/serializer,
//! Nix base32 / SRI hash codecs, and canonical Nix Ed25519 signature fingerprint logic.
//!
//! Matches Nix's `ValidPathInfo::fingerprint` (`1;<StorePath>;sha256:<nix32>;<NarSize>;<refs>`)
//! so real `nix copy --from` and `nix build --extra-substituters` natively verify Alakir's
//! cluster-signed `.narinfo` records without `--no-check-sigs`.

use std::collections::BTreeSet;

/// Default Nix store root prefix.
pub const DEFAULT_STORE_DIR: &str = "/nix/store";

/// Default binary cache priority advertised in `nix-cache-info` (lower than `cache.nixos.org` 40
/// so cluster-local/S3 builds are checked first).
pub const DEFAULT_CACHE_PRIORITY: u32 = 30;

/// Nix base32 alphabet (32 chars, omits `e`, `o`, `t`, `u`).
const NIX_BASE32_CHARS: &[u8; 32] = b"0123456789abcdfghijklmnpqrsvwxyz";

/// Allowed NAR compression extensions in `/nix-cache/nar/<filename>`.
const ALLOWED_NAR_EXTS: &[&str] = &["zst", "xz", "bz2", "gz", "lz4", "br"];

/// Render the static `nix-cache-info` payload served at `GET /nix-cache/nix-cache-info`.
pub fn render_nix_cache_info(store_dir: &str, priority: u32) -> String {
    format!("StoreDir: {store_dir}\nWantMassQuery: 1\nPriority: {priority}\n")
}

/// Validate a 32-character Nix store path hash (e.g. `8zqqjxfrvzcx9fsjw7wppmgzkh4073rd`).
pub fn is_valid_store_hash(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| NIX_BASE32_CHARS.contains(&b))
}

/// Validate a NAR filename under `/nix-cache/nar/<filename>` (prevents path traversal).
///
/// Accepts `<stem>.nar` or `<stem>.nar.<ext>` where `<stem>` is 16..=128 ASCII alphanumeric/`_`/`-`
/// chars and `<ext>` is a recognized Nix compression extension.
pub fn is_valid_nar_filename(name: &str) -> bool {
    if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains("..") {
        return false;
    }
    let stem = if let Some(s) = name.strip_suffix(".nar") {
        s
    } else if let Some((left, ext)) = name.rsplit_once('.') {
        if !ALLOWED_NAR_EXTS.contains(&ext) {
            return false;
        }
        let Some(s) = left.strip_suffix(".nar") else {
            return false;
        };
        s
    } else {
        return false;
    };
    (16..=128).contains(&stem.len())
        && stem
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Encode raw bytes using Nix's canonical base32 encoding (`nix hash convert --to nix32`).
pub fn encode_nix_base32(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return String::new();
    }
    let out_len = (bytes.len() * 8).div_ceil(5);
    let mut out = String::with_capacity(out_len);
    for n in (0..out_len).rev() {
        let b = n * 5;
        let i = b / 8;
        let j = b % 8;
        let mut c = (bytes[i] >> j) as usize;
        if i + 1 < bytes.len() && j > 3 {
            c |= (bytes[i + 1] as usize) << (8 - j);
        }
        out.push(NIX_BASE32_CHARS[c & 0x1f] as char);
    }
    out
}

/// Decode a Nix base32 string into raw bytes.
pub fn decode_nix_base32(s: &str) -> Result<Vec<u8>, String> {
    if s.is_empty() {
        return Ok(Vec::new());
    }
    let out_len = (s.len() * 5) / 8;
    let mut out = vec![0u8; out_len];
    for (n, ch) in s.bytes().rev().enumerate() {
        let Some(digit) = NIX_BASE32_CHARS.iter().position(|&c| c == ch) else {
            return Err(format!("invalid nixbase32 character: {:?}", ch as char));
        };
        let b = n * 5;
        let i = b / 8;
        let j = b % 8;
        if i < out_len {
            out[i] |= (digit as u8) << j;
        } else if digit != 0 {
            return Err("non-zero trailing bits in nixbase32".into());
        }
        let carry = digit >> (8 - j);
        if i + 1 < out_len {
            out[i + 1] |= carry as u8;
        } else if carry != 0 {
            return Err("overflow bits in nixbase32".into());
        }
    }
    Ok(out)
}

/// Parse a Nix SHA-256 hash string in any of the 3 Nix formats:
/// - `sha256:<52-char nixbase32>`
/// - `sha256:<64-char hex>`
/// - `sha256-<44-char standard base64>` (SRI)
pub fn parse_nix_sha256(s: &str) -> Result<[u8; 32], String> {
    if let Some(rest) = s.strip_prefix("sha256:") {
        if rest.len() == 52 {
            let bytes = decode_nix_base32(rest)?;
            return bytes
                .try_into()
                .map_err(|_| "decoded nixbase32 hash is not 32 bytes".to_string());
        }
        if rest.len() == 64 {
            return decode_hex_32(rest);
        }
        return Err(format!("unexpected sha256: hash length {}", rest.len()));
    }
    if let Some(rest) = s.strip_prefix("sha256-") {
        let bytes = decode_std_base64(rest)?;
        return bytes
            .try_into()
            .map_err(|_| "decoded SRI sha256 hash is not 32 bytes".to_string());
    }
    Err(format!("unsupported Nix hash format: {s}"))
}

/// Format a 32-byte SHA-256 digest in canonical Nix base32 (`sha256:<52 chars>`).
pub fn format_nix_sha256(digest: &[u8; 32]) -> String {
    format!("sha256:{}", encode_nix_base32(digest))
}

fn decode_hex_32(hex: &str) -> Result<[u8; 32], String> {
    let mut out = [0u8; 32];
    let bytes = hex.as_bytes();
    for i in 0..32 {
        let hi = hex_nibble(bytes[2 * i])?;
        let lo = hex_nibble(bytes[2 * i + 1])?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("invalid hex char: {:?}", b as char)),
    }
}

fn decode_std_base64(s: &str) -> Result<Vec<u8>, String> {
    let bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length".into());
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    let (chunks, _) = bytes.as_chunks::<4>();
    for chunk in chunks {
        let a = b64_val(chunk[0])?;
        let b = b64_val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = b64_val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = b64_val(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

fn b64_val(b: u8) -> Result<u8, String> {
    match b {
        b'A'..=b'Z' => Ok(b - b'A'),
        b'a'..=b'z' => Ok(b - b'a' + 26),
        b'0'..=b'9' => Ok(b - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err(format!("invalid base64 char: {:?}", b as char)),
    }
}

/// Parsed, validated Nix `.narinfo` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NarInfo {
    pub store_path: String,
    pub url: String,
    pub compression: String,
    pub file_hash: Option<String>,
    pub file_size: Option<u64>,
    pub nar_hash: String,
    pub nar_size: u64,
    /// Store-path basenames referenced by `store_path` (e.g. `abcd...-glibc-2.40`).
    pub references: Vec<String>,
    pub deriver: Option<String>,
    pub system: Option<String>,
    pub sigs: Vec<String>,
    pub ca: Option<String>,
}

impl NarInfo {
    /// Parse a Nix `.narinfo` text document and enforce required fields + store-path safety.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let mut store_path: Option<String> = None;
        let mut url: Option<String> = None;
        let mut compression: Option<String> = None;
        let mut file_hash: Option<String> = None;
        let mut file_size: Option<u64> = None;
        let mut nar_hash: Option<String> = None;
        let mut nar_size: Option<u64> = None;
        let mut references: Vec<String> = Vec::new();
        let mut deriver: Option<String> = None;
        let mut system: Option<String> = None;
        let mut sigs: Vec<String> = Vec::new();
        let mut ca: Option<String> = None;

        for line in raw.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((k, v)) = trimmed.split_once(':') else {
                return Err(format!("malformed narinfo line: {trimmed}"));
            };
            let key = k.trim();
            let val = v.trim();
            match key {
                "StorePath" => store_path = Some(val.to_string()),
                "URL" => url = Some(val.to_string()),
                "Compression" => compression = Some(val.to_string()),
                "FileHash" => file_hash = Some(val.to_string()),
                "FileSize" => {
                    file_size = Some(
                        val.parse::<u64>()
                            .map_err(|_| format!("invalid FileSize: {val}"))?,
                    );
                }
                "NarHash" => nar_hash = Some(val.to_string()),
                "NarSize" => {
                    nar_size = Some(
                        val.parse::<u64>()
                            .map_err(|_| format!("invalid NarSize: {val}"))?,
                    );
                }
                "References" => {
                    references = val
                        .split_whitespace()
                        .filter(|r| !r.is_empty())
                        .map(str::to_string)
                        .collect();
                }
                "Deriver" if !val.is_empty() && val != "unknown-deriver" => {
                    deriver = Some(val.to_string());
                }
                "System" if !val.is_empty() => {
                    system = Some(val.to_string());
                }
                "Sig" if !val.is_empty() => {
                    sigs.push(val.to_string());
                }
                "CA" if !val.is_empty() => {
                    ca = Some(val.to_string());
                }
                _ => {}
            }
        }

        let store_path = store_path.ok_or_else(|| "missing StorePath".to_string())?;
        let url = url.ok_or_else(|| "missing URL".to_string())?;
        let nar_hash = nar_hash.ok_or_else(|| "missing NarHash".to_string())?;
        let nar_size = nar_size.ok_or_else(|| "missing NarSize".to_string())?;
        let compression = compression.unwrap_or_else(|| "none".to_string());

        // Validate StorePath shape and NarHash syntax.
        let info = Self {
            store_path,
            url,
            compression,
            file_hash,
            file_size,
            nar_hash,
            nar_size,
            references,
            deriver,
            system,
            sigs,
            ca,
        };
        if info.store_hash().is_none() {
            return Err(format!("invalid StorePath: {}", info.store_path));
        }
        let _ = parse_nix_sha256(&info.nar_hash)?;
        if let Some(ref fh) = info.file_hash {
            let _ = parse_nix_sha256(fh)?;
        }
        if let Some(nar_name) = info.url.strip_prefix("nar/")
            && !is_valid_nar_filename(nar_name)
        {
            return Err(format!("invalid NAR URL: {}", info.url));
        }
        if !info.url.starts_with("nar/") {
            return Err(format!("URL must start with nar/: {}", info.url));
        }
        for r in &info.references {
            if r.contains('/') || r.contains("..") || r.len() < 34 || !is_valid_store_hash(&r[..32])
            {
                return Err(format!("invalid reference basename: {r}"));
            }
        }

        Ok(info)
    }

    /// Return the store directory prefix (e.g. `/nix/store`).
    pub fn store_dir(&self) -> Option<&str> {
        let (dir, _) = self.store_path.rsplit_once('/')?;
        if dir.is_empty() || !dir.starts_with('/') {
            return None;
        }
        Some(dir)
    }

    /// Extract and validate the 32-char Nix base32 hash from `StorePath` (`/nix/store/<hash>-<name>`).
    pub fn store_hash(&self) -> Option<&str> {
        let (_, base) = self.store_path.rsplit_once('/')?;
        if base.len() < 34 || base.as_bytes()[32] != b'-' {
            return None;
        }
        let hash = &base[..32];
        if !is_valid_store_hash(hash) {
            return None;
        }
        let name = &base[33..];
        if name.is_empty() || name.contains('/') || name.contains("..") {
            return None;
        }
        Some(hash)
    }

    /// Compute the exact Nix canonical signature fingerprint:
    /// `1;<StorePath>;sha256:<52-char-nixbase32>;<NarSize>;<sorted full reference paths joined by ','>`.
    pub fn fingerprint(&self) -> Result<String, String> {
        let store_dir = self
            .store_dir()
            .ok_or_else(|| format!("invalid StorePath dir: {}", self.store_path))?;
        let nar_digest = parse_nix_sha256(&self.nar_hash)?;
        let canonical_hash = format_nix_sha256(&nar_digest);
        let full_refs: BTreeSet<String> = self
            .references
            .iter()
            .map(|r| format!("{store_dir}/{r}"))
            .collect();
        let refs_joined: Vec<&str> = full_refs.iter().map(String::as_str).collect();
        Ok(format!(
            "1;{};{};{};{}",
            self.store_path,
            canonical_hash,
            self.nar_size,
            refs_joined.join(",")
        ))
    }

    /// Return true if `self.sigs` already contains a signature issued by `key_name`.
    pub fn has_signature_by(&self, key_name: &str) -> bool {
        let prefix = format!("{key_name}:");
        self.sigs.iter().any(|s| s.starts_with(&prefix))
    }

    /// Append a signature (`<key_name>:<base64>`) if not already present.
    pub fn add_signature(&mut self, sig: String) {
        if !self.sigs.contains(&sig) {
            self.sigs.push(sig);
        }
    }

    /// Render the `.narinfo` back to canonical Nix wire format.
    pub fn render(&self) -> String {
        let mut out = String::new();
        out.push_str(&format!("StorePath: {}\n", self.store_path));
        out.push_str(&format!("URL: {}\n", self.url));
        out.push_str(&format!("Compression: {}\n", self.compression));
        if let Some(ref fh) = self.file_hash {
            out.push_str(&format!("FileHash: {fh}\n"));
        }
        if let Some(fs) = self.file_size {
            out.push_str(&format!("FileSize: {fs}\n"));
        }
        out.push_str(&format!("NarHash: {}\n", self.nar_hash));
        out.push_str(&format!("NarSize: {}\n", self.nar_size));
        if self.references.is_empty() {
            // Nix's `NarInfo` wire parser requires a space after `References:` even when empty;
            // omitting it causes Nix 2.35+ to parse the following `Deriver:` line as a reference!
            out.push_str("References: \n");
        } else {
            out.push_str(&format!("References: {}\n", self.references.join(" ")));
        }
        if let Some(ref drv) = self.deriver {
            out.push_str(&format!("Deriver: {drv}\n"));
        }
        if let Some(ref sys) = self.system {
            out.push_str(&format!("System: {sys}\n"));
        }
        for sig in &self.sigs {
            out.push_str(&format!("Sig: {sig}\n"));
        }
        if let Some(ref ca) = self.ca {
            out.push_str(&format!("CA: {ca}\n"));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nix_base32_matches_known_empty_sha256_vector() {
        // SHA-256("") = e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855
        let empty_sha256: [u8; 32] = [
            0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f,
            0xb9, 0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b,
            0x78, 0x52, 0xb8, 0x55,
        ];
        let nix32 = encode_nix_base32(&empty_sha256);
        assert_eq!(
            nix32,
            "0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73"
        );
        let decoded = decode_nix_base32(&nix32).unwrap();
        assert_eq!(decoded.as_slice(), &empty_sha256);

        // Parse all 3 Nix hash encodings into the exact same 32-byte digest.
        assert_eq!(
            parse_nix_sha256("sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73")
                .unwrap(),
            empty_sha256
        );
        assert_eq!(
            parse_nix_sha256(
                "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
            )
            .unwrap(),
            empty_sha256
        );
        assert_eq!(
            parse_nix_sha256("sha256-47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=").unwrap(),
            empty_sha256
        );
    }

    #[test]
    fn narinfo_parse_render_fingerprint_and_reject_traversal() {
        let raw = "\
StorePath: /nix/store/8zqqjxfrvzcx9fsjw7wppmgzkh4073rd-alakir-0.1.0
URL: nar/0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73.nar.zst
Compression: zstd
FileHash: sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73
FileSize: 1234
NarHash: sha256-47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=
NarSize: 4096
References: 8zqqjxfrvzcx9fsjw7wppmgzkh4073rd-alakir-0.1.0 0mdqa9w1p6cmli6976v4wi0sw9r4p5pr-glibc-2.40
Deriver: 11111111111111111111111111111111-alakir-0.1.0.drv
";
        let mut info = NarInfo::parse(raw).unwrap();
        assert_eq!(info.store_hash(), Some("8zqqjxfrvzcx9fsjw7wppmgzkh4073rd"));
        // Fingerprint normalizes SRI NarHash -> sha256:<nix32> and sorts full reference paths!
        assert_eq!(
            info.fingerprint().unwrap(),
            "1;/nix/store/8zqqjxfrvzcx9fsjw7wppmgzkh4073rd-alakir-0.1.0;\
sha256:0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73;4096;\
/nix/store/0mdqa9w1p6cmli6976v4wi0sw9r4p5pr-glibc-2.40,\
/nix/store/8zqqjxfrvzcx9fsjw7wppmgzkh4073rd-alakir-0.1.0"
        );

        info.add_signature("alakir-1:AAAA".into());
        assert!(info.has_signature_by("alakir-1"));
        let reparsed = NarInfo::parse(&info.render()).unwrap();
        assert_eq!(reparsed, info);

        // Empty References must still emit a trailing space (`References: \n`) for Nix 2.35+.
        let mut empty_refs = info.clone();
        empty_refs.references.clear();
        let empty_rendered = empty_refs.render();
        assert!(empty_rendered.contains("References: \n"));
        assert!(!empty_rendered.contains("References:\n"));
        assert_eq!(NarInfo::parse(&empty_rendered).unwrap(), empty_refs);

        // Path traversal / invalid URL must fail closed.
        assert!(!is_valid_nar_filename("../etc/passwd.nar"));
        assert!(!is_valid_nar_filename("short.nar"));
        assert!(is_valid_nar_filename(
            "0mdqa9w1p6cmli6976v4wi0sw9r4p5prkj7lzfd1877wk11c9c73.nar.zst"
        ));
        assert!(!is_valid_store_hash("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee")); // 'e' not in nixbase32
    }

    #[test]
    fn pbt_nix_base32_roundtrip_arbitrary_digests() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for _ in 0..500 {
            let mut digest = [0u8; 32];
            let (chunks, _) = digest.as_chunks_mut::<8>();
            for chunk in chunks {
                state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                z ^= z >> 31;
                chunk.copy_from_slice(&z.to_le_bytes());
            }
            let enc = encode_nix_base32(&digest);
            assert_eq!(enc.len(), 52);
            let dec = decode_nix_base32(&enc).unwrap();
            assert_eq!(dec.as_slice(), &digest);
        }
    }
}
