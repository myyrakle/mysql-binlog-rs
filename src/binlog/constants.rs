//! Binlog 이벤트 타입, 컬럼 타입 등 상수

/// 공통 이벤트 헤더 크기 (binlog v4)
pub const EVENT_HEADER_LEN: usize = 19;

/// binlog 파일 매직 넘버 `\xfebin`
pub const BINLOG_MAGIC: [u8; 4] = [0xfe, b'b', b'i', b'n'];

/// CRC32 체크섬 길이
pub const CHECKSUM_LEN: usize = 4;

/// 이벤트 헤더 플래그
pub mod event_flags {
    pub const LOG_EVENT_BINLOG_IN_USE_F: u16 = 0x0001;
    pub const LOG_EVENT_THREAD_SPECIFIC_F: u16 = 0x0004;
    pub const LOG_EVENT_SUPPRESS_USE_F: u16 = 0x0008;
    /// 서버가 만들어낸 가짜 이벤트 (예: 스트림 시작 시 ROTATE). log_pos 를 신뢰하면 안 됨.
    pub const LOG_EVENT_ARTIFICIAL_F: u16 = 0x0020;
    pub const LOG_EVENT_RELAY_LOG_F: u16 = 0x0040;
}

/// Rows 이벤트 플래그
pub mod rows_flags {
    pub const STMT_END_F: u16 = 0x0001;
    pub const NO_FOREIGN_KEY_CHECKS_F: u16 = 0x0002;
    pub const RELAXED_UNIQUE_CHECKS_F: u16 = 0x0004;
    pub const COMPLETE_ROWS_F: u16 = 0x0008;
}

/// Binlog 체크섬 알고리즘
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChecksumAlg {
    Off,
    Crc32,
}

impl ChecksumAlg {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(ChecksumAlg::Off),
            1 => Some(ChecksumAlg::Crc32),
            // 255 = UNDEF (5.6.1 이전 서버)
            _ => None,
        }
    }

    /// `@@global.binlog_checksum` 값으로부터
    pub fn from_name(name: &str) -> Self {
        if name.eq_ignore_ascii_case("CRC32") {
            ChecksumAlg::Crc32
        } else {
            ChecksumAlg::Off
        }
    }

    pub fn trailer_len(&self) -> usize {
        match self {
            ChecksumAlg::Off => 0,
            ChecksumAlg::Crc32 => CHECKSUM_LEN,
        }
    }
}

macro_rules! event_types {
    ($($name:ident = $val:expr),* $(,)?) => {
        /// Binlog 이벤트 타입
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum EventType {
            $($name,)*
            /// 알 수 없는 타입 (MariaDB 전용 이벤트 등)
            Other(u8),
        }

        impl EventType {
            pub fn from_u8(v: u8) -> Self {
                match v {
                    $($val => EventType::$name,)*
                    other => EventType::Other(other),
                }
            }

            pub fn as_u8(&self) -> u8 {
                match self {
                    $(EventType::$name => $val,)*
                    EventType::Other(v) => *v,
                }
            }
        }
    };
}

event_types! {
    Unknown = 0,
    StartV3 = 1,
    Query = 2,
    Stop = 3,
    Rotate = 4,
    Intvar = 5,
    Slave = 7,
    AppendBlock = 9,
    DeleteFile = 11,
    Rand = 13,
    UserVar = 14,
    FormatDescription = 15,
    Xid = 16,
    BeginLoadQuery = 17,
    ExecuteLoadQuery = 18,
    TableMap = 19,
    WriteRowsV1 = 23,
    UpdateRowsV1 = 24,
    DeleteRowsV1 = 25,
    Incident = 26,
    Heartbeat = 27,
    Ignorable = 28,
    RowsQuery = 29,
    WriteRows = 30,
    UpdateRows = 31,
    DeleteRows = 32,
    Gtid = 33,
    AnonymousGtid = 34,
    PreviousGtids = 35,
    TransactionContext = 36,
    ViewChange = 37,
    XaPrepare = 38,
    PartialUpdateRows = 39,
    TransactionPayload = 40,
    HeartbeatV2 = 41,
    GtidTagged = 42,
}

impl EventType {
    pub fn is_rows_event(&self) -> bool {
        matches!(
            self,
            EventType::WriteRowsV1
                | EventType::UpdateRowsV1
                | EventType::DeleteRowsV1
                | EventType::WriteRows
                | EventType::UpdateRows
                | EventType::DeleteRows
                | EventType::PartialUpdateRows
        )
    }
}

/// MySQL 컬럼 타입 (`enum_field_types`)
pub mod column_type {
    pub const DECIMAL: u8 = 0;
    pub const TINY: u8 = 1;
    pub const SHORT: u8 = 2;
    pub const LONG: u8 = 3;
    pub const FLOAT: u8 = 4;
    pub const DOUBLE: u8 = 5;
    pub const NULL: u8 = 6;
    pub const TIMESTAMP: u8 = 7;
    pub const LONGLONG: u8 = 8;
    pub const INT24: u8 = 9;
    pub const DATE: u8 = 10;
    pub const TIME: u8 = 11;
    pub const DATETIME: u8 = 12;
    pub const YEAR: u8 = 13;
    pub const NEWDATE: u8 = 14;
    pub const VARCHAR: u8 = 15;
    pub const BIT: u8 = 16;
    pub const TIMESTAMP2: u8 = 17;
    pub const DATETIME2: u8 = 18;
    pub const TIME2: u8 = 19;
    pub const TYPED_ARRAY: u8 = 20;
    pub const VECTOR: u8 = 242;
    pub const INVALID: u8 = 243;
    pub const BOOL: u8 = 244;
    pub const JSON: u8 = 245;
    pub const NEWDECIMAL: u8 = 246;
    pub const ENUM: u8 = 247;
    pub const SET: u8 = 248;
    pub const TINY_BLOB: u8 = 249;
    pub const MEDIUM_BLOB: u8 = 250;
    pub const LONG_BLOB: u8 = 251;
    pub const BLOB: u8 = 252;
    pub const VAR_STRING: u8 = 253;
    pub const STRING: u8 = 254;
    pub const GEOMETRY: u8 = 255;

    /// TABLE_MAP optional metadata 의 SIGNEDNESS 비트가 할당되는 타입
    pub fn is_numeric(t: u8) -> bool {
        matches!(
            t,
            TINY | SHORT | INT24 | LONG | LONGLONG | DECIMAL | NEWDECIMAL | FLOAT | DOUBLE | YEAR
        )
    }

    /// 문자셋 메타데이터가 할당되는 타입 (실제 타입 기준, ENUM/SET 제외)
    pub fn is_character(t: u8) -> bool {
        matches!(
            t,
            STRING | VAR_STRING | VARCHAR | BLOB | TINY_BLOB | MEDIUM_BLOB | LONG_BLOB
        )
    }

    pub fn is_enum_or_set(t: u8) -> bool {
        matches!(t, ENUM | SET)
    }

    pub fn name(t: u8) -> &'static str {
        match t {
            DECIMAL => "DECIMAL",
            TINY => "TINYINT",
            SHORT => "SMALLINT",
            LONG => "INT",
            FLOAT => "FLOAT",
            DOUBLE => "DOUBLE",
            NULL => "NULL",
            TIMESTAMP | TIMESTAMP2 => "TIMESTAMP",
            LONGLONG => "BIGINT",
            INT24 => "MEDIUMINT",
            DATE | NEWDATE => "DATE",
            TIME | TIME2 => "TIME",
            DATETIME | DATETIME2 => "DATETIME",
            YEAR => "YEAR",
            VARCHAR | VAR_STRING => "VARCHAR",
            BIT => "BIT",
            TYPED_ARRAY => "TYPED_ARRAY",
            VECTOR => "VECTOR",
            JSON => "JSON",
            NEWDECIMAL => "DECIMAL",
            ENUM => "ENUM",
            SET => "SET",
            TINY_BLOB | MEDIUM_BLOB | LONG_BLOB | BLOB => "BLOB",
            STRING => "CHAR",
            GEOMETRY => "GEOMETRY",
            _ => "UNKNOWN",
        }
    }
}

/// binary collation 번호 (`binary`) — 이 collation 의 문자 컬럼은 바이트열로 다룬다
pub const BINARY_COLLATION: u64 = 63;
