//! MySQL binlog 이벤트 포맷 (v4) 디코딩
//!
//! - `event`: 공통 헤더, 이벤트 타입별 구조체, 상태를 가진 `EventDecoder`
//! - `table_map`, `rows`, `value`: row 기반 복제(RBR) 이벤트 해석
//! - `decimal`, `jsonb`: DECIMAL / 바이너리 JSON 값 디코딩
//! - `file`: 로컬 binlog 파일 읽기

pub mod constants;
pub mod decimal;
pub mod event;
pub mod file;
pub mod jsonb;
pub mod rows;
pub mod table_map;
pub mod value;

pub use constants::{ChecksumAlg, EventType};
pub use event::{
    BinlogEvent, EventData, EventDecoder, EventHeader, FormatDescriptionEvent, GtidEvent,
    QueryEvent, RotateEvent,
};
pub use rows::{RowChange, RowImage, RowsEvent, RowsKind};
pub use table_map::{ColumnInfo, TableMapEvent};
pub use value::CellValue;
