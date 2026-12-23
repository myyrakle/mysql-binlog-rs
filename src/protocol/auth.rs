//! 핸드셰이크 및 인증
//!
//! 지원 플러그인:
//! - `mysql_native_password`: SHA1(password) XOR SHA1(scramble + SHA1(SHA1(password)))
//! - `caching_sha2_password`: SHA256 기반 fast auth + RSA 공개키 full auth (TLS 불필요)
//! - `sha256_password`: RSA 공개키 방식 (TLS 연결이면 평문)
//! - `mysql_clear_password`: TLS 연결에서만
//!
//! 서버가 AuthSwitchRequest 로 다른 플러그인을 요구하면 따라간다.

use super::capabilities as caps;
use super::packet::PacketStream;
use super::tls::{SslMode, SslOptions};
use super::{is_err, is_ok, parse_err_packet};
use crate::buf::{Reader, WriteExt};
use crate::crypto::rsa::RsaPublicKey;
use crate::crypto::{sha1::sha1, sha256::sha256};
use crate::error::{CdcError, Result};

pub const NATIVE_PASSWORD: &str = "mysql_native_password";
pub const CACHING_SHA2_PASSWORD: &str = "caching_sha2_password";
pub const SHA256_PASSWORD: &str = "sha256_password";

/// utf8mb4_general_ci — 5.5 이상의 모든 서버가 아는 utf8mb4 collation
pub const DEFAULT_COLLATION: u8 = 45;

/// 서버 Initial Handshake (protocol v10)
#[derive(Debug, Clone)]
pub struct Handshake {
    pub protocol_version: u8,
    pub server_version: String,
    pub connection_id: u32,
    pub scramble: Vec<u8>,
    pub capabilities: u32,
    pub collation: u8,
    pub status_flags: u16,
    pub auth_plugin: String,
}

impl Handshake {
    pub fn parse(data: &[u8]) -> Result<Self> {
        if is_err(data) {
            return Err(parse_err_packet(data));
        }
        let mut r = Reader::new(data);
        let protocol_version = r.u8()?;
        if protocol_version != 10 {
            return Err(CdcError::protocol(format!(
                "unsupported handshake protocol version {}",
                protocol_version
            )));
        }
        let server_version = r.null_terminated_string();
        let connection_id = r.u32()?;
        let mut scramble = r.take(8)?.to_vec();
        r.u8()?; // filler
        let cap_low = r.u16()? as u32;

        let mut capabilities = cap_low;
        let mut collation = 0;
        let mut status_flags = 0;
        let mut auth_plugin = String::new();

        if !r.is_empty() {
            collation = r.u8()?;
            status_flags = r.u16()?;
            let cap_high = r.u16()? as u32;
            capabilities |= cap_high << 16;
            let auth_data_len = r.u8()? as usize;
            r.skip(10)?; // reserved

            if capabilities & caps::SECURE_CONNECTION != 0 {
                let len = std::cmp::max(13, auth_data_len.saturating_sub(8));
                let part2 = r.take(len.min(r.remaining()))?;
                // 마지막 NUL 제외
                let part2 = match part2.last() {
                    Some(0) => &part2[..part2.len() - 1],
                    _ => part2,
                };
                scramble.extend_from_slice(part2);
            }
            if capabilities & caps::PLUGIN_AUTH != 0 {
                auth_plugin = r.null_terminated_string();
            }
        }

        if auth_plugin.is_empty() {
            auth_plugin = NATIVE_PASSWORD.to_string();
        }

        Ok(Handshake {
            protocol_version,
            server_version,
            connection_id,
            scramble,
            capabilities,
            collation,
            status_flags,
            auth_plugin,
        })
    }
}

/// `mysql_native_password` 스크램블
pub fn scramble_native(password: &[u8], nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let stage1 = sha1(password);
    let stage2 = sha1(&stage1);
    let mut buf = nonce.to_vec();
    buf.extend_from_slice(&stage2);
    let stage3 = sha1(&buf);
    stage1
        .iter()
        .zip(stage3.iter())
        .map(|(a, b)| a ^ b)
        .collect()
}

/// `caching_sha2_password` 스크램블:
/// XOR(SHA256(password), SHA256(SHA256(SHA256(password)) + nonce))
pub fn scramble_sha2(password: &[u8], nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let p1 = sha256(password);
    let p2 = sha256(&p1);
    let mut buf = p2.to_vec();
    buf.extend_from_slice(nonce);
    let p3 = sha256(&buf);
    p1.iter().zip(p3.iter()).map(|(a, b)| a ^ b).collect()
}

/// full authentication 용: (password + NUL) XOR nonce 를 RSA-OAEP 로 암호화
pub fn encrypt_password_rsa(password: &[u8], nonce: &[u8], pem: &str) -> Result<Vec<u8>> {
    let key = RsaPublicKey::from_pem(pem)?;
    let mut plain = password.to_vec();
    plain.push(0);
    if !nonce.is_empty() {
        for (i, b) in plain.iter_mut().enumerate() {
            *b ^= nonce[i % nonce.len()];
        }
    }
    key.encrypt_oaep(&plain)
}

pub const CLEAR_PASSWORD: &str = "mysql_clear_password";

/// password + NUL (TLS 위에서만 보낸다)
fn cleartext(password: &[u8]) -> Vec<u8> {
    let mut v = password.to_vec();
    v.push(0);
    v
}

/// 플러그인별 최초 auth response. `secure` 는 TLS 로 보호되는 연결인지 여부.
fn initial_auth_response(
    plugin: &str,
    password: &[u8],
    nonce: &[u8],
    secure: bool,
) -> Result<Vec<u8>> {
    Ok(match plugin {
        CACHING_SHA2_PASSWORD => scramble_sha2(password, nonce),
        SHA256_PASSWORD => {
            if password.is_empty() {
                vec![0]
            } else if secure {
                cleartext(password)
            } else {
                // 공개키 요청
                vec![1]
            }
        }
        CLEAR_PASSWORD => {
            if !secure {
                return Err(CdcError::AuthError(
                    "mysql_clear_password 는 TLS 연결에서만 사용할 수 있습니다".to_string(),
                ));
            }
            cleartext(password)
        }
        _ => scramble_native(password, nonce),
    })
}

pub struct AuthParams<'a> {
    pub host: &'a str,
    pub user: &'a str,
    pub password: &'a str,
    pub database: Option<&'a str>,
    /// 서버 공개키를 미리 알고 있다면 (PEM). 없으면 서버에 요청한다.
    pub server_public_key: Option<&'a str>,
    pub ssl: &'a SslOptions,
}

/// 서버가 TLS 를 지원하고 옵션이 원하면 SSLRequest 후 TLS 로 전환. 전환했으면 true.
fn negotiate_tls(
    stream: &mut PacketStream,
    handshake: &Handshake,
    params: &AuthParams,
    client_caps: u32,
) -> Result<bool> {
    let mode = params.ssl.mode;
    if mode == SslMode::Disabled {
        return Ok(false);
    }
    if handshake.capabilities & caps::SSL == 0 {
        if mode.is_required() {
            return Err(CdcError::ConnectionError(
                "서버가 TLS 를 지원하지 않습니다 (ssl mode 가 REQUIRED 이상)".to_string(),
            ));
        }
        return Ok(false);
    }

    #[cfg(feature = "tls")]
    {
        let (config, server_name) = super::tls::client_config(params.ssl, params.host)?;
        // SSLRequest: HandshakeResponse 의 앞부분(32바이트)만 보낸다
        let mut p = Vec::with_capacity(32);
        p.put_u32(client_caps | caps::SSL);
        p.put_u32(16 * 1024 * 1024);
        p.put_u8(DEFAULT_COLLATION);
        p.extend_from_slice(&[0u8; 23]);
        stream.write_packet(&p)?;
        stream.upgrade_tls(config, server_name)?;
        Ok(true)
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = (stream, client_caps);
        if mode.is_required() {
            return Err(CdcError::Unsupported(
                "TLS 를 쓰려면 `tls` feature 를 켜고 빌드해야 합니다".to_string(),
            ));
        }
        Ok(false)
    }
}

/// 핸드셰이크 응답 전송 및 인증 완료까지 진행
pub fn authenticate(
    stream: &mut PacketStream,
    handshake: &Handshake,
    params: &AuthParams,
) -> Result<u32> {
    let mut client_caps = caps::LONG_PASSWORD
        | caps::LONG_FLAG
        | caps::PROTOCOL_41
        | caps::TRANSACTIONS
        | caps::SECURE_CONNECTION
        | caps::MULTI_RESULTS
        | caps::PLUGIN_AUTH
        | caps::PLUGIN_AUTH_LENENC_CLIENT_DATA;
    if params.database.is_some() {
        client_caps |= caps::CONNECT_WITH_DB;
    }
    client_caps &= handshake.capabilities | caps::PLUGIN_AUTH_LENENC_CLIENT_DATA;
    if handshake.capabilities & caps::PROTOCOL_41 == 0 {
        return Err(CdcError::Unsupported(
            "서버가 CLIENT_PROTOCOL_41 을 지원하지 않습니다 (MySQL 4.1 미만)".to_string(),
        ));
    }

    let secure = negotiate_tls(stream, handshake, params, client_caps)?;
    if secure {
        client_caps |= caps::SSL;
    }

    let password = params.password.as_bytes();
    let mut plugin = handshake.auth_plugin.clone();
    if ![NATIVE_PASSWORD, CACHING_SHA2_PASSWORD, SHA256_PASSWORD].contains(&plugin.as_str()) {
        // 모르는 플러그인이면 native 로 시도 (서버가 AuthSwitch 로 다시 요청함)
        plugin = NATIVE_PASSWORD.to_string();
    }
    let mut nonce = handshake.scramble.clone();
    let auth_response = initial_auth_response(&plugin, password, &nonce, secure)?;

    let mut p = Vec::with_capacity(128);
    p.put_u32(client_caps);
    p.put_u32(16 * 1024 * 1024);
    p.put_u8(DEFAULT_COLLATION);
    p.extend_from_slice(&[0u8; 23]);
    p.put_null_terminated(params.user.as_bytes());
    if client_caps & caps::PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
        p.put_lenenc_bytes(&auth_response);
    } else {
        p.put_u8(auth_response.len() as u8);
        p.extend_from_slice(&auth_response);
    }
    if let Some(db) = params.database {
        p.put_null_terminated(db.as_bytes());
    }
    p.put_null_terminated(plugin.as_bytes());
    stream.write_packet(&p)?;

    loop {
        let packet = stream.read_packet()?;
        match packet.first() {
            Some(0x00) => return Ok(client_caps),
            Some(0xff) => {
                return Err(match parse_err_packet(&packet) {
                    CdcError::ServerError { code, message, .. } => {
                        CdcError::AuthError(format!("[{}] {}", code, message))
                    }
                    e => e,
                })
            }
            // AuthSwitchRequest
            Some(0xfe) => {
                let mut r = Reader::new(&packet[1..]);
                plugin = r.null_terminated_string();
                let data = r.rest();
                nonce = match data.last() {
                    Some(0) => data[..data.len() - 1].to_vec(),
                    _ => data.to_vec(),
                };
                let resp = match plugin.as_str() {
                    NATIVE_PASSWORD | CACHING_SHA2_PASSWORD | SHA256_PASSWORD | CLEAR_PASSWORD => {
                        initial_auth_response(&plugin, password, &nonce, secure)?
                    }
                    other => {
                        return Err(CdcError::Unsupported(format!(
                            "인증 플러그인 '{}' 은 지원하지 않습니다",
                            other
                        )))
                    }
                };
                stream.write_packet(&resp)?;
            }
            // AuthMoreData
            Some(0x01) => {
                let data = &packet[1..];
                match plugin.as_str() {
                    CACHING_SHA2_PASSWORD => match data.first() {
                        // fast auth 성공: 다음 패킷은 OK
                        Some(0x03) => continue,
                        // full auth 필요: TLS 면 평문, 아니면 RSA
                        Some(0x04) if secure => stream.write_packet(&cleartext(password))?,
                        Some(0x04) => {
                            if let Some(pem) = params.server_public_key {
                                let enc = encrypt_password_rsa(password, &nonce, pem)?;
                                stream.write_packet(&enc)?;
                            } else {
                                // 공개키 요청
                                stream.write_packet(&[0x02])?;
                            }
                        }
                        // 공개키 (PEM)
                        _ => {
                            let pem = String::from_utf8_lossy(data);
                            let enc = encrypt_password_rsa(password, &nonce, &pem)?;
                            stream.write_packet(&enc)?;
                        }
                    },
                    SHA256_PASSWORD => {
                        let pem = String::from_utf8_lossy(data);
                        let enc = encrypt_password_rsa(password, &nonce, &pem)?;
                        stream.write_packet(&enc)?;
                    }
                    _ => {
                        return Err(CdcError::protocol(format!(
                            "unexpected AuthMoreData for plugin {}",
                            plugin
                        )))
                    }
                }
            }
            _ if is_ok(&packet) => return Ok(client_caps),
            other => {
                return Err(CdcError::protocol(format!(
                    "unexpected packet during authentication: {:?}",
                    other
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(b: &[u8]) -> String {
        b.iter().map(|x| format!("{:02x}", x)).collect()
    }

    #[test]
    fn native_scramble_matches_reference() {
        // 참조값: MySQL 공식 알고리즘을 독립적으로 계산한 결과
        let nonce: Vec<u8> = (1u8..=20).collect();
        let s = scramble_native(b"secret", &nonce);
        assert_eq!(s.len(), 20);
        // 서버 측 검증: SHA1(nonce + stored) XOR s == SHA1(password), SHA1(SHA1(password)) == stored
        let stored = sha1(&sha1(b"secret"));
        let mut buf = nonce.clone();
        buf.extend_from_slice(&stored);
        let x = sha1(&buf);
        let candidate: Vec<u8> = s.iter().zip(x.iter()).map(|(a, b)| a ^ b).collect();
        assert_eq!(hex(&sha1(&candidate)), hex(&stored));
        assert!(scramble_native(b"", &nonce).is_empty());
    }

    #[test]
    fn sha2_scramble_verifies_like_server() {
        let nonce: Vec<u8> = (1u8..=20).collect();
        let s = scramble_sha2(b"secret", &nonce);
        // 서버 측 검증: XOR(s, SHA256(stored + nonce)) 를 SHA256 하면 stored
        let stored = sha256(&sha256(b"secret"));
        let mut buf = stored.to_vec();
        buf.extend_from_slice(&nonce);
        let x = sha256(&buf);
        let candidate: Vec<u8> = s.iter().zip(x.iter()).map(|(a, b)| a ^ b).collect();
        assert_eq!(sha256(&candidate), stored);
    }

    #[test]
    fn parses_handshake() {
        let mut p = vec![10];
        p.extend_from_slice(b"8.0.36\0");
        p.extend_from_slice(&42u32.to_le_bytes());
        p.extend_from_slice(b"abcdefgh");
        p.push(0);
        let caps = caps::PROTOCOL_41 | caps::SECURE_CONNECTION | caps::PLUGIN_AUTH;
        p.extend_from_slice(&(caps as u16).to_le_bytes());
        p.push(255);
        p.extend_from_slice(&2u16.to_le_bytes());
        p.extend_from_slice(&((caps >> 16) as u16).to_le_bytes());
        p.push(21);
        p.extend_from_slice(&[0u8; 10]);
        p.extend_from_slice(b"ijklmnopqrst\0");
        p.extend_from_slice(b"caching_sha2_password\0");

        let h = Handshake::parse(&p).unwrap();
        assert_eq!(h.server_version, "8.0.36");
        assert_eq!(h.connection_id, 42);
        assert_eq!(h.scramble, b"abcdefghijklmnopqrst");
        assert_eq!(h.auth_plugin, CACHING_SHA2_PASSWORD);
    }
}
