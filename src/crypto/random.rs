//! 난수 바이트 생성 (RSA-OAEP seed 용)
//!
//! 가능하면 운영체제의 `/dev/urandom` 을 사용하고, 없으면 시간·주소 기반 엔트로피를
//! SHA-256 으로 섞어서 사용한다.

use super::sha256::sha256;
use std::io::Read;
use std::time::{SystemTime, UNIX_EPOCH};

pub fn fill(buf: &mut [u8]) {
    if let Ok(mut f) = std::fs::File::open("/dev/urandom") {
        if f.read_exact(buf).is_ok() {
            return;
        }
    }

    let mut counter = 0u64;
    let mut filled = 0;
    while filled < buf.len() {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let stack_addr = &counter as *const u64 as usize;
        let mut seed = Vec::new();
        seed.extend_from_slice(&nanos.to_le_bytes());
        seed.extend_from_slice(&stack_addr.to_le_bytes());
        seed.extend_from_slice(&counter.to_le_bytes());
        seed.extend_from_slice(&std::process::id().to_le_bytes());
        let block = sha256(&seed);
        let n = (buf.len() - filled).min(block.len());
        buf[filled..filled + n].copy_from_slice(&block[..n]);
        filled += n;
        counter += 1;
    }
}
