//! MySQL 클라이언트/서버 프로토콜 (외부 의존성 없이 직접 구현)
//!
//! - `packet`: 패킷 프레이밍
//! - `auth`: 핸드셰이크 및 인증 플러그인
//! - `conn`: 텍스트 프로토콜 쿼리 + 복제용 커맨드

pub mod auth;
pub mod conn;
pub mod packet;
pub mod tls;

pub use conn::{ConnectOptions, Connection, QueryResult, Row};
pub use tls::{SslMode, SslOptions};

use crate::buf::Reader;
use crate::error::{CdcError, Result};

/// Client/Server capability flags
pub mod capabilities {
    pub const LONG_PASSWORD: u32 = 1;
    pub const FOUND_ROWS: u32 = 1 << 1;
    pub const LONG_FLAG: u32 = 1 << 2;
    pub const CONNECT_WITH_DB: u32 = 1 << 3;
    pub const PROTOCOL_41: u32 = 1 << 9;
    pub const SSL: u32 = 1 << 11;
    pub const TRANSACTIONS: u32 = 1 << 13;
    pub const SECURE_CONNECTION: u32 = 1 << 15;
    pub const MULTI_RESULTS: u32 = 1 << 17;
    pub const PLUGIN_AUTH: u32 = 1 << 19;
    pub const PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 1 << 21;
}

/// 커맨드 바이트
pub mod commands {
    pub const COM_QUIT: u8 = 0x01;
    pub const COM_QUERY: u8 = 0x03;
    pub const COM_PING: u8 = 0x0e;
    pub const COM_BINLOG_DUMP: u8 = 0x12;
    pub const COM_REGISTER_SLAVE: u8 = 0x15;
    pub const COM_BINLOG_DUMP_GTID: u8 = 0x1e;
}

/// 서버 status flag 중 사용하는 것
pub const SERVER_MORE_RESULTS_EXISTS: u16 = 0x0008;

pub const OK_HEADER: u8 = 0x00;
pub const EOF_HEADER: u8 = 0xfe;
pub const ERR_HEADER: u8 = 0xff;

/// OK 패킷
#[derive(Debug, Clone, Default)]
pub struct OkPacket {
    pub affected_rows: u64,
    pub last_insert_id: u64,
    pub status_flags: u16,
    pub warnings: u16,
    pub info: String,
}

impl OkPacket {
    pub fn parse(data: &[u8]) -> Result<Self> {
        let mut r = Reader::new(data);
        r.u8()?; // 0x00 또는 0xfe
        let affected_rows = r.lenenc_int()?;
        let last_insert_id = r.lenenc_int()?;
        let status_flags = r.u16()?;
        let warnings = r.u16()?;
        let info = String::from_utf8_lossy(r.rest()).into_owned();
        Ok(OkPacket {
            affected_rows,
            last_insert_id,
            status_flags,
            warnings,
            info,
        })
    }
}

/// ERR 패킷을 `CdcError::ServerError` 로 변환
pub fn parse_err_packet(data: &[u8]) -> CdcError {
    let mut r = Reader::new(data);
    let parse = |r: &mut Reader| -> Result<CdcError> {
        r.u8()?;
        let code = r.u16()?;
        let mut state = String::new();
        if r.peek_u8() == Some(b'#') {
            r.u8()?;
            state = String::from_utf8_lossy(r.take(5)?).into_owned();
        }
        let message = String::from_utf8_lossy(r.rest()).into_owned();
        Ok(CdcError::ServerError {
            code,
            state,
            message,
        })
    };
    parse(&mut r).unwrap_or_else(|_| CdcError::protocol("malformed ERR packet"))
}

pub fn is_err(data: &[u8]) -> bool {
    data.first() == Some(&ERR_HEADER)
}

pub fn is_ok(data: &[u8]) -> bool {
    data.first() == Some(&OK_HEADER)
}

/// 레거시 EOF 패킷 (0xfe, 길이 < 9)
pub fn is_eof(data: &[u8]) -> bool {
    data.first() == Some(&EOF_HEADER) && data.len() < 9
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_err_packet() {
        let mut p = vec![0xff, 0x48, 0x04, b'#'];
        p.extend_from_slice(b"HY000");
        p.extend_from_slice(b"boom");
        match parse_err_packet(&p) {
            CdcError::ServerError {
                code,
                state,
                message,
            } => {
                assert_eq!(code, 1096);
                assert_eq!(state, "HY000");
                assert_eq!(message, "boom");
            }
            e => panic!("unexpected {:?}", e),
        }
    }

    #[test]
    fn parses_ok_packet() {
        let ok = OkPacket::parse(&[0x00, 0x03, 0x05, 0x02, 0x00, 0x01, 0x00]).unwrap();
        assert_eq!(ok.affected_rows, 3);
        assert_eq!(ok.last_insert_id, 5);
        assert_eq!(ok.status_flags, 2);
        assert_eq!(ok.warnings, 1);
    }
}
