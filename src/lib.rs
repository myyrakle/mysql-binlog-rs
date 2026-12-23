//! MySQL Binlog CDC (Change Data Capture) — 외부 크레이트 의존성 없는 순수 Rust 구현
//!
//! - `protocol`: MySQL 클라이언트 프로토콜 (핸드셰이크, native/caching_sha2/sha256 인증, 텍스트 쿼리)
//! - `client`: 복제 프로토콜 (COM_REGISTER_SLAVE, COM_BINLOG_DUMP[_GTID], heartbeat, 재접속)
//! - `binlog`: binlog v4 이벤트 디코딩 (FDE, 체크섬, TABLE_MAP, rows v1/v2, JSON, DECIMAL, GTID ...)
//! - `cdc`: 스냅샷 + 스트리밍을 행 단위 변경 이벤트로 변환
//! - `gtid`, `offset`: GTID 집합과 재시작 위치 관리
//! - `crypto`: SHA-1, SHA-256, RSA-OAEP, CRC32 직접 구현

pub mod binlog;
pub mod buf;
pub mod cdc;
pub mod client;
pub mod crypto;
pub mod error;
pub mod gtid;
pub mod json;
pub mod offset;
pub mod protocol;

pub use binlog::file::BinlogFileReader;
pub use binlog::{BinlogEvent, CellValue, EventData, EventDecoder, EventType};
pub use cdc::{CdcConfig, CdcEngine, CdcMessage, ChangeEvent, OperationType, SnapshotMode};
pub use client::{
    BinlogClientConfig, BinlogStream, ReconnectPolicy, ShutdownHandle, StartPosition,
};
pub use error::{CdcError, Result};
pub use gtid::{Gtid, GtidSet};
pub use offset::{BinlogOffset, BinlogPosition, SourceInfo};
pub use protocol::{ConnectOptions, Connection};
