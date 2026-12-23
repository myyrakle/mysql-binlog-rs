//! Binlog 처리 위치 추적 (Offset 및 SourceInfo)
//!
//! Binlog 파일명 + 위치, 그리고 (GTID 모드라면) 처리 완료한 GTID 집합으로 재시작 지점을 표현한다.
//! 예: "mysql-bin.000003" 파일의 4097 바이트 위치

use crate::error::{CdcError, Result};
use crate::gtid::GtidSet;
use crate::json::JsonValue;
use std::fmt;
use std::path::Path;
use std::str::FromStr;

/// Binlog 파일 위치 정보
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BinlogPosition {
    /// 바이너리 로그 파일명 (e.g., "mysql-bin.000001")
    pub filename: String,
    /// 바이트 위치 (다음에 읽을 이벤트의 시작)
    pub position: u64,
}

impl BinlogPosition {
    pub fn new(filename: impl Into<String>, position: u64) -> Self {
        BinlogPosition {
            filename: filename.into(),
            position,
        }
    }

    /// 파일명에서 시퀀스 번호 추출
    pub fn file_sequence(&self) -> Option<u64> {
        self.filename
            .rsplit('.')
            .next()
            .and_then(|s| s.parse().ok())
    }
}

impl fmt::Display for BinlogPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.filename, self.position)
    }
}

impl FromStr for BinlogPosition {
    type Err = CdcError;

    fn from_str(s: &str) -> Result<Self> {
        let (file, pos) = s
            .trim()
            .rsplit_once(':')
            .ok_or_else(|| CdcError::Other(format!("invalid binlog position: {}", s)))?;
        Ok(BinlogPosition::new(
            file,
            pos.parse()
                .map_err(|_| CdcError::Other(format!("invalid binlog position: {}", s)))?,
        ))
    }
}

/// Binlog 처리 오프셋 (상태 저장용)
///
/// 항상 트랜잭션 경계(커밋 직후)를 가리키도록 갱신해야 재시작 시 중복/누락이 없다.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinlogOffset {
    pub binlog_position: BinlogPosition,
    /// 처리 완료한 GTID 집합 (GTID 모드가 아니면 비어 있음)
    pub gtid_set: GtidSet,
}

impl BinlogOffset {
    pub fn new(position: BinlogPosition, gtid_set: GtidSet) -> Self {
        BinlogOffset {
            binlog_position: position,
            gtid_set,
        }
    }

    pub fn update_position(&mut self, filename: String, position: u64) {
        self.binlog_position = BinlogPosition::new(filename, position);
    }

    /// 텍스트 직렬화:
    /// ```text
    /// file=mysql-bin.000003
    /// pos=4097
    /// gtid=uuid:1-100
    /// ```
    pub fn to_text(&self) -> String {
        format!(
            "file={}\npos={}\ngtid={}\n",
            self.binlog_position.filename, self.binlog_position.position, self.gtid_set
        )
    }

    pub fn from_text(s: &str) -> Result<Self> {
        let mut file = None;
        let mut pos = None;
        let mut gtid = String::new();
        for line in s.lines() {
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            match k.trim() {
                "file" => file = Some(v.trim().to_string()),
                "pos" => {
                    pos = Some(
                        v.trim()
                            .parse::<u64>()
                            .map_err(|_| CdcError::Other(format!("invalid pos: {}", v)))?,
                    )
                }
                "gtid" => gtid = v.trim().to_string(),
                _ => {}
            }
        }
        Ok(BinlogOffset {
            binlog_position: BinlogPosition::new(
                file.ok_or_else(|| CdcError::Other("offset: missing file".to_string()))?,
                pos.ok_or_else(|| CdcError::Other("offset: missing pos".to_string()))?,
            ),
            gtid_set: GtidSet::parse(&gtid)?,
        })
    }

    /// 원자적으로 파일에 저장 (임시 파일에 쓴 뒤 rename)
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, self.to_text())?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    /// 파일에서 로드. 파일이 없으면 `None`.
    pub fn load(path: impl AsRef<Path>) -> Result<Option<Self>> {
        match std::fs::read_to_string(path) {
            Ok(s) => Ok(Some(Self::from_text(&s)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
}

/// 이벤트 출처 정보 (Debezium 의 SourceInfo 와 유사)
#[derive(Debug, Clone, PartialEq)]
pub struct SourceInfo {
    pub server_id: u32,
    pub binlog_filename: String,
    /// 이 이벤트가 속한 rows/query 이벤트의 다음 위치
    pub binlog_position: u64,
    pub gtid: Option<String>,
    /// 이벤트 타임스탬프 (epoch 초)
    pub ts_sec: u32,
    /// rows 이벤트 내 행 번호
    pub row: Option<u64>,
    pub snapshot: bool,
    pub database: Option<String>,
    pub table: Option<String>,
    pub thread_id: Option<u32>,
}

impl SourceInfo {
    pub fn new(server_id: u32, binlog_filename: String) -> Self {
        SourceInfo {
            server_id,
            binlog_filename,
            binlog_position: 4,
            gtid: None,
            ts_sec: 0,
            row: None,
            snapshot: false,
            database: None,
            table: None,
            thread_id: None,
        }
    }

    pub fn to_json(&self) -> JsonValue {
        let opt_str = |v: &Option<String>| match v {
            Some(s) => JsonValue::String(s.clone()),
            None => JsonValue::Null,
        };
        JsonValue::Object(vec![
            ("server_id".into(), JsonValue::UInt(self.server_id as u64)),
            (
                "file".into(),
                JsonValue::String(self.binlog_filename.clone()),
            ),
            ("pos".into(), JsonValue::UInt(self.binlog_position)),
            ("gtid".into(), opt_str(&self.gtid)),
            ("ts_sec".into(), JsonValue::UInt(self.ts_sec as u64)),
            (
                "row".into(),
                self.row.map(JsonValue::UInt).unwrap_or(JsonValue::Null),
            ),
            ("snapshot".into(), JsonValue::Bool(self.snapshot)),
            ("db".into(), opt_str(&self.database)),
            ("table".into(), opt_str(&self.table)),
            (
                "thread".into(),
                self.thread_id
                    .map(|t| JsonValue::UInt(t as u64))
                    .unwrap_or(JsonValue::Null),
            ),
        ])
    }
}

impl fmt::Display for SourceInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SourceInfo {{ server_id: {}, file: {}, pos: {}, gtid: {:?} }}",
            self.server_id, self.binlog_filename, self.binlog_position, self.gtid
        )
    }
}

/// CDC 처리 상태
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProcessingState {
    Snapshotting,
    Streaming,
    Stopped,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binlog_position_parse() {
        let pos = BinlogPosition::new("mysql-bin.000123", 4096);
        assert_eq!(pos.file_sequence(), Some(123));
        assert_eq!(
            "mysql-bin.000123:4096".parse::<BinlogPosition>().unwrap(),
            pos
        );
        assert!(
            BinlogPosition::new("mysql-bin.000002", 4)
                > BinlogPosition::new("mysql-bin.000001", 999)
        );
    }

    #[test]
    fn offset_text_roundtrip() {
        let off = BinlogOffset::new(
            BinlogPosition::new("mysql-bin.000003", 4097),
            GtidSet::parse("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5").unwrap(),
        );
        assert_eq!(BinlogOffset::from_text(&off.to_text()).unwrap(), off);

        let dir = std::env::temp_dir().join(format!("binlog-offset-{}", std::process::id()));
        off.save(&dir).unwrap();
        assert_eq!(BinlogOffset::load(&dir).unwrap(), Some(off));
        std::fs::remove_file(&dir).unwrap();
    }

    #[test]
    fn source_info_json() {
        let mut info = SourceInfo::new(1, "mysql-bin.000001".to_string());
        info.database = Some("test_db".to_string());
        let json = info.to_json().to_json_string();
        assert!(json.starts_with(r#"{"server_id":1,"file":"mysql-bin.000001""#));
        assert!(json.contains(r#""db":"test_db""#));
    }
}
