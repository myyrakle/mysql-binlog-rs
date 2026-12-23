//! 외부 크레이트 없이 구현한 암호/체크섬 primitive
//!
//! - SHA-1: `mysql_native_password`, RSA-OAEP 패딩
//! - SHA-256: `caching_sha2_password` 스크램블
//! - RSA-OAEP: TLS 없이 `caching_sha2_password`/`sha256_password` full authentication
//! - CRC32: binlog 이벤트 체크섬 검증

pub mod base64;
pub mod crc32;
pub mod random;
pub mod rsa;
pub mod sha1;
pub mod sha256;
