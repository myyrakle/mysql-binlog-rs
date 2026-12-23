//! CDC 관련 에러 타입

use std::fmt;
use std::io;

#[derive(Debug)]
pub enum CdcError {
    /// MySQL 연결 에러
    ConnectionError(String),
    /// 인증 실패
    AuthError(String),
    /// 서버가 돌려준 ERR 패킷
    ServerError {
        code: u16,
        state: String,
        message: String,
    },
    /// Binlog 파싱 에러
    BinlogParseError(String),
    /// 체크섬 불일치
    ChecksumMismatch { expected: u32, actual: u32 },
    /// 유효하지 않은 이벤트
    InvalidEvent(String),
    /// GTID 처리 에러
    GtidError(String),
    /// 쿼리 실행 에러
    QueryError(String),
    /// I/O 에러
    IoError(io::Error),
    /// 프로토콜 에러
    ProtocolError(String),
    /// 지원하지 않는 기능
    Unsupported(String),
    /// 채널이 닫힘
    ChannelClosed,
    /// 기타
    Other(String),
}

impl fmt::Display for CdcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CdcError::ConnectionError(m) => write!(f, "MySQL 연결 에러: {}", m),
            CdcError::AuthError(m) => write!(f, "인증 에러: {}", m),
            CdcError::ServerError {
                code,
                state,
                message,
            } => write!(f, "서버 에러 {} ({}): {}", code, state, message),
            CdcError::BinlogParseError(m) => write!(f, "Binlog 파싱 에러: {}", m),
            CdcError::ChecksumMismatch { expected, actual } => write!(
                f,
                "Binlog 체크섬 불일치: expected=0x{:08x}, actual=0x{:08x}",
                expected, actual
            ),
            CdcError::InvalidEvent(m) => write!(f, "유효하지 않은 이벤트: {}", m),
            CdcError::GtidError(m) => write!(f, "GTID 처리 에러: {}", m),
            CdcError::QueryError(m) => write!(f, "쿼리 실행 에러: {}", m),
            CdcError::IoError(e) => write!(f, "I/O 에러: {}", e),
            CdcError::ProtocolError(m) => write!(f, "프로토콜 에러: {}", m),
            CdcError::Unsupported(m) => write!(f, "지원하지 않는 기능: {}", m),
            CdcError::ChannelClosed => write!(f, "채널이 닫혔습니다"),
            CdcError::Other(m) => write!(f, "예상치 못한 에러: {}", m),
        }
    }
}

impl std::error::Error for CdcError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CdcError::IoError(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for CdcError {
    fn from(err: io::Error) -> Self {
        CdcError::IoError(err)
    }
}

impl CdcError {
    pub(crate) fn parse(msg: impl Into<String>) -> Self {
        CdcError::BinlogParseError(msg.into())
    }

    pub(crate) fn protocol(msg: impl Into<String>) -> Self {
        CdcError::ProtocolError(msg.into())
    }

    /// 연결이 끊겨 재접속으로 복구할 수 있는 에러인지 여부
    pub fn is_disconnect(&self) -> bool {
        match self {
            CdcError::IoError(e) => matches!(
                e.kind(),
                io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::ConnectionReset
                    | io::ErrorKind::ConnectionAborted
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
            ),
            _ => false,
        }
    }
}

pub type Result<T> = std::result::Result<T, CdcError>;
