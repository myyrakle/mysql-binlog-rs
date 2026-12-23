//! MySQL CDC 엔진 — 스냅샷 + binlog 스트리밍을 애플리케이션 수준 변경 이벤트로 변환
//!
//! 1. (선택) 일관된 스냅샷: `FLUSH TABLES WITH READ LOCK` → `START TRANSACTION WITH CONSISTENT
//!    SNAPSHOT` → binlog 위치 기록 → `UNLOCK TABLES` → 테이블 전체 SELECT
//! 2. 스냅샷 시점 위치부터 binlog 스트리밍
//! 3. TABLE_MAP 에 컬럼 이름이 없으면(binlog_row_metadata=MINIMAL) information_schema 로 보강
//!
//! 주의: 보강에 쓰는 스키마는 "현재" 스키마다. 과거 binlog 를 재생하는 도중 DDL 이 있었다면
//! 컬럼 이름이 어긋날 수 있으므로 `binlog_row_metadata=FULL` 사용을 권장한다.

use crate::binlog::constants::column_type as ct;
use crate::binlog::event::{BinlogEvent, EventData};
use crate::binlog::rows::{RowImage, RowsEvent, RowsKind};
use crate::binlog::table_map::TableMapEvent;
use crate::binlog::value::CellValue;
use crate::client::{
    current_position, BinlogClientConfig, BinlogStream, ReconnectPolicy, ShutdownHandle,
    StartPosition,
};
use crate::error::{CdcError, Result};
use crate::gtid::GtidSet;
use crate::json::{self, JsonValue};
use crate::offset::{BinlogOffset, BinlogPosition, ProcessingState, SourceInfo};
use crate::protocol::conn::{quote_ident, quote_string, Row};
use crate::protocol::{ConnectOptions, Connection};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

/// 변경 연산 타입
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperationType {
    /// 스냅샷으로 읽은 행
    Read,
    Insert,
    Update,
    Delete,
    Ddl,
}

impl OperationType {
    pub fn as_str(&self) -> &'static str {
        match self {
            OperationType::Read => "READ",
            OperationType::Insert => "INSERT",
            OperationType::Update => "UPDATE",
            OperationType::Delete => "DELETE",
            OperationType::Ddl => "DDL",
        }
    }
}

/// 컬럼 이름 → 값 (컬럼 순서 유지)
pub type RowData = Vec<(String, CellValue)>;

/// CDC 변경 이벤트
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeEvent {
    pub op: OperationType,
    pub database: String,
    pub table: String,
    pub before: Option<RowData>,
    pub after: Option<RowData>,
    /// DDL 문장
    pub query: Option<String>,
    pub gtid: Option<String>,
    /// 이벤트 시각 (epoch 초)
    pub timestamp: u32,
    pub primary_key: Vec<String>,
    pub source: SourceInfo,
}

impl ChangeEvent {
    pub fn get_after(&self, column: &str) -> Option<&CellValue> {
        get(self.after.as_ref()?, column)
    }

    pub fn get_before(&self, column: &str) -> Option<&CellValue> {
        get(self.before.as_ref()?, column)
    }

    pub fn to_json(&self) -> JsonValue {
        let row = |r: &Option<RowData>| match r {
            Some(cols) => {
                JsonValue::Object(cols.iter().map(|(k, v)| (k.clone(), v.to_json())).collect())
            }
            None => JsonValue::Null,
        };
        let mut fields = vec![
            (
                "op".to_string(),
                JsonValue::String(self.op.as_str().to_string()),
            ),
            ("db".to_string(), JsonValue::String(self.database.clone())),
            ("table".to_string(), JsonValue::String(self.table.clone())),
            ("before".to_string(), row(&self.before)),
            ("after".to_string(), row(&self.after)),
        ];
        if let Some(q) = &self.query {
            fields.push(("query".to_string(), JsonValue::String(q.clone())));
        }
        fields.push((
            "pk".to_string(),
            JsonValue::Array(
                self.primary_key
                    .iter()
                    .map(|k| JsonValue::String(k.clone()))
                    .collect(),
            ),
        ));
        fields.push(("ts_sec".to_string(), JsonValue::UInt(self.timestamp as u64)));
        fields.push((
            "gtid".to_string(),
            self.gtid
                .clone()
                .map(JsonValue::String)
                .unwrap_or(JsonValue::Null),
        ));
        fields.push(("source".to_string(), self.source.to_json()));
        JsonValue::Object(fields)
    }
}

fn get<'a>(row: &'a RowData, column: &str) -> Option<&'a CellValue> {
    row.iter().find(|(k, _)| k == column).map(|(_, v)| v)
}

/// 엔진이 내보내는 메시지
#[derive(Debug, Clone, PartialEq)]
pub enum CdcMessage {
    /// 행 변경 / DDL / 스냅샷 행
    Change(ChangeEvent),
    /// 트랜잭션 커밋(또는 스냅샷 완료) 지점. 이 오프셋을 저장해 두면 재시작 시
    /// 이미 처리한 트랜잭션을 다시 받지 않는다.
    Commit(BinlogOffset),
}

/// 스냅샷 모드
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotMode {
    /// 초기 스냅샷 후 스트리밍 (저장된 오프셋이 있으면 스냅샷 생략)
    Initial,
    /// 스냅샷만 하고 종료
    InitialOnly,
    /// 스키마/위치만 확정하고 스트리밍 (기존 데이터는 읽지 않음)
    SchemaOnly,
    /// 스냅샷 없이 현재 위치(또는 저장된 오프셋)부터 스트리밍
    Never,
}

/// CDC 엔진 설정
#[derive(Debug, Clone)]
pub struct CdcConfig {
    pub connect: ConnectOptions,
    /// replica server_id (서버의 다른 replica 와 겹치면 안 됨)
    pub server_id: u32,
    /// 대상 데이터베이스. 비어 있으면 시스템 DB 를 제외한 전체.
    pub databases: Vec<String>,
    /// 대상 테이블 ("db.table" 또는 "table"). None 이면 대상 DB 의 전체.
    pub tables: Option<Vec<String>>,
    pub snapshot_mode: SnapshotMode,
    pub include_ddl: bool,
    /// 이전 실행에서 저장한 오프셋 (재시작)
    pub start_offset: Option<BinlogOffset>,
    pub heartbeat_interval: Option<Duration>,
    /// false 면 현재 binlog 끝까지 읽고 종료
    pub blocking: bool,
    pub reconnect: Option<ReconnectPolicy>,
}

impl Default for CdcConfig {
    fn default() -> Self {
        CdcConfig {
            connect: ConnectOptions::default(),
            server_id: 65_535,
            databases: Vec::new(),
            tables: None,
            snapshot_mode: SnapshotMode::Never,
            include_ddl: true,
            start_offset: None,
            heartbeat_interval: Some(Duration::from_secs(30)),
            blocking: true,
            reconnect: Some(ReconnectPolicy::default()),
        }
    }
}

const SYSTEM_DATABASES: [&str; 4] = ["mysql", "sys", "information_schema", "performance_schema"];

/// information_schema 기반 테이블 스키마
#[derive(Debug, Clone, PartialEq)]
pub struct TableSchema {
    pub database: String,
    pub table: String,
    pub columns: Vec<SchemaColumn>,
}

impl TableSchema {
    pub fn primary_key(&self) -> Vec<String> {
        self.columns
            .iter()
            .filter(|c| c.is_primary_key)
            .map(|c| c.name.clone())
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SchemaColumn {
    pub name: String,
    /// DATA_TYPE (소문자, 예: "int", "varchar", "json")
    pub data_type: String,
    /// COLUMN_TYPE (예: "int unsigned", "enum('a','b')")
    pub column_type: String,
    pub charset: Option<String>,
    pub nullable: bool,
    pub is_primary_key: bool,
    pub unsigned: bool,
    pub enum_values: Option<Vec<String>>,
    pub set_values: Option<Vec<String>>,
}

impl SchemaColumn {
    fn is_text(&self) -> bool {
        self.charset.is_some() && self.charset.as_deref() != Some("binary")
    }
}

/// "enum('a','b''c')" → ["a", "b'c"]
fn parse_enum_values(column_type: &str) -> Vec<String> {
    let inner = match (column_type.find('('), column_type.rfind(')')) {
        (Some(a), Some(b)) if b > a => &column_type[a + 1..b],
        _ => return Vec::new(),
    };
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\'' if in_quote => {
                if chars.peek() == Some(&'\'') {
                    chars.next();
                    cur.push('\'');
                } else {
                    in_quote = false;
                    out.push(std::mem::take(&mut cur));
                }
            }
            '\'' => in_quote = true,
            '\\' if in_quote => {
                if let Some(n) = chars.next() {
                    cur.push(n);
                }
            }
            c if in_quote => cur.push(c),
            _ => {}
        }
    }
    out
}

/// MySQL CDC 엔진
pub struct CdcEngine {
    config: CdcConfig,
    meta: Option<Connection>,
    schemas: HashMap<(String, String), Arc<TableSchema>>,
    stream: Option<BinlogStream>,
    queue: VecDeque<CdcMessage>,
    /// 마지막으로 내보낸 Commit 오프셋
    last_commit: Option<BinlogOffset>,
    state: ProcessingState,
    start: Option<StartPosition>,
    gtid_mode: bool,
    warnings: Vec<String>,
}

impl CdcEngine {
    pub fn new(config: CdcConfig) -> Self {
        CdcEngine {
            config,
            meta: None,
            schemas: HashMap::new(),
            stream: None,
            queue: VecDeque::new(),
            last_commit: None,
            state: ProcessingState::Stopped,
            start: None,
            gtid_mode: false,
            warnings: Vec::new(),
        }
    }

    pub fn config(&self) -> &CdcConfig {
        &self.config
    }

    pub fn state(&self) -> ProcessingState {
        self.state
    }

    /// 서버 설정 점검 중 발견한 경고 (binlog_row_image 등)
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    pub fn is_gtid_mode(&self) -> bool {
        self.gtid_mode
    }

    fn meta(&mut self) -> Result<&mut Connection> {
        if self.meta.is_none() {
            let mut opts = self.config.connect.clone();
            opts.database = None;
            let mut conn = Connection::connect(&opts)?;
            // TIMESTAMP 텍스트 값을 UTC 로 받기 위해
            conn.execute("SET time_zone = '+00:00'")?;
            self.meta = Some(conn);
        }
        Ok(self.meta.as_mut().expect("meta connection"))
    }

    /// 접속 및 서버 설정 점검
    pub fn start(&mut self) -> Result<()> {
        let mut warnings = Vec::new();
        let conn = self.meta()?;

        let log_bin = conn.query_first("SELECT @@global.log_bin")?;
        if log_bin.as_deref() != Some("1") && log_bin.as_deref() != Some("ON") {
            return Err(CdcError::QueryError(
                "log_bin 이 비활성화되어 있습니다".to_string(),
            ));
        }
        let format = conn
            .query_first("SELECT @@global.binlog_format")?
            .unwrap_or_default();
        if !format.eq_ignore_ascii_case("ROW") {
            return Err(CdcError::QueryError(format!(
                "binlog_format 이 ROW 여야 합니다 (현재: {})",
                format
            )));
        }
        if let Ok(Some(image)) = conn.query_first("SELECT @@global.binlog_row_image") {
            if !image.eq_ignore_ascii_case("FULL") {
                warnings.push(format!(
                    "binlog_row_image={} — 변경되지 않은 컬럼은 before/after 에서 빠질 수 있습니다",
                    image
                ));
            }
        }
        if let Ok(Some(meta)) = conn.query_first("SELECT @@global.binlog_row_metadata") {
            if !meta.eq_ignore_ascii_case("FULL") {
                warnings.push(
                    "binlog_row_metadata=MINIMAL — 컬럼 이름을 information_schema 의 현재 스키마로 보강합니다"
                        .to_string(),
                );
            }
        }
        #[cfg(not(feature = "zstd"))]
        if let Ok(Some(c)) = conn.query_first("SELECT @@global.binlog_transaction_compression") {
            if c == "1" || c.eq_ignore_ascii_case("ON") {
                warnings.push(
                    "binlog_transaction_compression=ON — `zstd` feature 없이 빌드되어 압축 트랜잭션을 해석할 수 없습니다"
                        .to_string(),
                );
            }
        }
        let gtid_mode = matches!(
            conn.query_first("SELECT @@global.gtid_mode"),
            Ok(Some(ref m)) if m.eq_ignore_ascii_case("ON")
        );

        self.gtid_mode = gtid_mode;
        self.warnings = warnings;

        if let Some(off) = self.config.start_offset.clone() {
            self.start = Some(if gtid_mode && !off.gtid_set.is_empty() {
                StartPosition::Gtid(off.gtid_set)
            } else {
                StartPosition::Offset(off)
            });
        }
        Ok(())
    }

    fn ddl_database_included(&self, db: &str) -> bool {
        if self.config.databases.is_empty() {
            !db.is_empty() && !SYSTEM_DATABASES.contains(&db.to_ascii_lowercase().as_str())
        } else {
            self.config.databases.iter().any(|d| d == db)
        }
    }

    /// 대상 테이블인지
    pub fn is_included(&self, database: &str, table: &str) -> bool {
        let db_ok = if self.config.databases.is_empty() {
            !SYSTEM_DATABASES.contains(&database.to_ascii_lowercase().as_str())
        } else {
            self.config.databases.iter().any(|d| d == database)
        };
        if !db_ok {
            return false;
        }
        match &self.config.tables {
            None => true,
            Some(list) => list.iter().any(|t| match t.split_once('.') {
                Some((d, tb)) => d == database && tb == table,
                None => t == table,
            }),
        }
    }

    /// information_schema 에서 테이블 스키마 조회 (캐시)
    pub fn table_schema(
        &mut self,
        database: &str,
        table: &str,
    ) -> Result<Option<Arc<TableSchema>>> {
        let key = (database.to_string(), table.to_string());
        if let Some(s) = self.schemas.get(&key) {
            return Ok(Some(s.clone()));
        }
        let sql = format!(
            "SELECT COLUMN_NAME, DATA_TYPE, COLUMN_TYPE, CHARACTER_SET_NAME, IS_NULLABLE, COLUMN_KEY \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = {} AND TABLE_NAME = {} \
             ORDER BY ORDINAL_POSITION",
            quote_string(database),
            quote_string(table)
        );
        let r = self.meta()?.query(&sql)?;
        if r.rows.is_empty() {
            return Ok(None);
        }
        let columns = (0..r.rows.len())
            .map(|i| {
                let s = |c: usize| r.get_str(i, c);
                let data_type = s(1).unwrap_or_default().to_ascii_lowercase();
                let column_type = s(2).unwrap_or_default().to_ascii_lowercase();
                let raw_column_type = s(2).unwrap_or_default();
                SchemaColumn {
                    name: s(0).unwrap_or_default(),
                    unsigned: column_type.contains("unsigned"),
                    enum_values: (data_type == "enum").then(|| parse_enum_values(&raw_column_type)),
                    set_values: (data_type == "set").then(|| parse_enum_values(&raw_column_type)),
                    data_type,
                    column_type,
                    charset: s(3),
                    nullable: s(4).as_deref() == Some("YES"),
                    is_primary_key: s(5).as_deref() == Some("PRI"),
                }
            })
            .collect();
        let schema = Arc::new(TableSchema {
            database: database.to_string(),
            table: table.to_string(),
            columns,
        });
        self.schemas.insert(key, schema.clone());
        Ok(Some(schema))
    }

    /// 대상 테이블 목록
    pub fn list_tables(&mut self) -> Result<Vec<(String, String)>> {
        let r = self.meta()?.query(
            "SELECT TABLE_SCHEMA, TABLE_NAME FROM information_schema.TABLES \
             WHERE TABLE_TYPE = 'BASE TABLE' ORDER BY TABLE_SCHEMA, TABLE_NAME",
        )?;
        let mut out = Vec::new();
        for i in 0..r.rows.len() {
            let (Some(db), Some(t)) = (r.get_str(i, 0), r.get_str(i, 1)) else {
                continue;
            };
            if self.is_included(&db, &t) {
                out.push((db, t));
            }
        }
        Ok(out)
    }

    /// 일관된 스냅샷. 각 행을 `OperationType::Read` 이벤트로 `sink` 에 전달하고,
    /// 스냅샷 시점의 오프셋을 반환한다 (이후 스트리밍 시작 지점으로 설정됨).
    pub fn snapshot<F>(&mut self, mut sink: F) -> Result<BinlogOffset>
    where
        F: FnMut(ChangeEvent) -> Result<()>,
    {
        self.state = ProcessingState::Snapshotting;
        let with_data = self.config.snapshot_mode != SnapshotMode::SchemaOnly;
        let tables = self.list_tables()?;
        for (db, t) in &tables {
            self.table_schema(db, t)?;
        }

        let conn = self.meta()?;
        // 전역 읽기 잠금 (RELOAD 권한 필요). 실패하면 잠금 없이 진행 — 위치와 데이터 사이에
        // 들어온 쓰기가 중복 전달될 수 있다.
        let locked = conn.execute("FLUSH TABLES WITH READ LOCK").is_ok();
        let res = (|| -> Result<BinlogOffset> {
            conn.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")?;
            conn.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")?;
            let (pos, gtids) = current_position(conn)?;
            Ok(BinlogOffset::new(pos, gtids))
        })();
        if locked {
            let _ = conn.execute("UNLOCK TABLES");
        }
        let offset = res?;
        if !locked {
            self.warnings.push(
                "FLUSH TABLES WITH READ LOCK 실패 — 잠금 없는 스냅샷 (스냅샷 직후 변경이 중복될 수 있음)"
                    .to_string(),
            );
        }

        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as u32)
            .unwrap_or(0);
        let server_id = self.config.server_id;

        if with_data {
            for (db, t) in &tables {
                let schema = match self.schemas.get(&(db.clone(), t.clone())) {
                    Some(s) => s.clone(),
                    None => continue,
                };
                let sql = format!("SELECT * FROM {}.{}", quote_ident(db), quote_ident(t));
                let pk = schema.primary_key();
                let mut row_no = 0u64;
                let conn = self.meta()?;
                conn.query_each(&sql, |columns, row| {
                    let after = text_row_to_data(&schema, columns, row)?;
                    let mut source =
                        SourceInfo::new(server_id, offset.binlog_position.filename.clone());
                    source.binlog_position = offset.binlog_position.position;
                    source.snapshot = true;
                    source.ts_sec = ts;
                    source.row = Some(row_no);
                    source.database = Some(db.clone());
                    source.table = Some(t.clone());
                    row_no += 1;
                    sink(ChangeEvent {
                        op: OperationType::Read,
                        database: db.clone(),
                        table: t.clone(),
                        before: None,
                        after: Some(after),
                        query: None,
                        gtid: None,
                        timestamp: ts,
                        primary_key: pk.clone(),
                        source,
                    })
                })?;
            }
        }
        self.meta()?.execute("COMMIT")?;

        self.start = Some(if self.gtid_mode && !offset.gtid_set.is_empty() {
            StartPosition::Gtid(offset.gtid_set.clone())
        } else {
            StartPosition::Offset(offset.clone())
        });
        Ok(offset)
    }

    /// binlog 스트리밍 시작 (start → snapshot 이후 또는 단독으로 호출)
    pub fn start_streaming(&mut self) -> Result<()> {
        if self.meta.is_none() {
            self.start()?;
        }
        let start = self.start.clone().unwrap_or(StartPosition::Current);
        let stream = BinlogStream::connect(BinlogClientConfig {
            connect: self.config.connect.clone(),
            server_id: self.config.server_id,
            start,
            blocking: self.config.blocking,
            heartbeat_interval: self.config.heartbeat_interval,
            verify_checksum: true,
            register_replica: true,
            reconnect: self.config.reconnect.clone(),
        })?;
        self.stream = Some(stream);
        self.state = ProcessingState::Streaming;
        Ok(())
    }

    /// 다음 메시지 (변경 또는 커밋 지점). non-blocking 모드에서 끝에 도달하면 `None`.
    pub fn next_message(&mut self) -> Result<Option<CdcMessage>> {
        loop {
            if let Some(m) = self.queue.pop_front() {
                return Ok(Some(m));
            }
            if self.stream.is_none() {
                self.start_streaming()?;
            }
            let ev = match self.stream.as_mut().expect("stream").next_event()? {
                Some(ev) => ev,
                None => {
                    self.state = ProcessingState::Stopped;
                    return Ok(None);
                }
            };
            self.handle_event(ev)?;

            // 트랜잭션 경계를 넘었으면 Commit 메시지
            let committed = self.stream.as_ref().expect("stream").committed_offset();
            if self.last_commit.as_ref() != Some(committed) {
                self.last_commit = Some(committed.clone());
                self.queue.push_back(CdcMessage::Commit(committed.clone()));
            }
        }
    }

    /// 다음 변경 이벤트 (커밋 메시지는 건너뜀)
    pub fn next_change(&mut self) -> Result<Option<ChangeEvent>> {
        loop {
            match self.next_message()? {
                Some(CdcMessage::Change(ev)) => return Ok(Some(ev)),
                Some(CdcMessage::Commit(_)) => continue,
                None => return Ok(None),
            }
        }
    }

    /// 재시작에 안전한 오프셋 (마지막으로 커밋된 트랜잭션 직후)
    pub fn committed_offset(&self) -> Option<BinlogOffset> {
        self.stream.as_ref().map(|s| s.committed_offset().clone())
    }

    /// 다른 스레드에서 스트리밍을 멈출 수 있는 핸들
    pub fn shutdown_handle(&self) -> Option<ShutdownHandle> {
        self.stream.as_ref().map(|s| s.shutdown_handle())
    }

    /// 설정에 따라 스냅샷 + 스트리밍을 수행하며 메시지마다 콜백 호출.
    /// `CdcMessage::Commit` 을 받았을 때 오프셋을 저장하면 정확히 이어서 재시작할 수 있다.
    pub fn run<F>(&mut self, mut callback: F) -> Result<()>
    where
        F: FnMut(CdcMessage) -> Result<()>,
    {
        self.start()?;
        let need_snapshot = match self.config.snapshot_mode {
            SnapshotMode::Never => false,
            SnapshotMode::Initial | SnapshotMode::SchemaOnly => self.config.start_offset.is_none(),
            SnapshotMode::InitialOnly => true,
        };
        if need_snapshot {
            let offset = self.snapshot(|ev| callback(CdcMessage::Change(ev)))?;
            self.last_commit = Some(offset.clone());
            callback(CdcMessage::Commit(offset))?;
            if self.config.snapshot_mode == SnapshotMode::InitialOnly {
                self.state = ProcessingState::Stopped;
                return Ok(());
            }
        }
        while let Some(m) = self.next_message()? {
            callback(m)?;
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        if let Some(s) = self.stream.take() {
            s.shutdown_handle().shutdown();
        }
        if let Some(c) = self.meta.take() {
            c.close();
        }
        self.state = ProcessingState::Stopped;
    }

    fn handle_event(&mut self, ev: BinlogEvent) -> Result<()> {
        match ev.data {
            EventData::TableMap(tm) => {
                if self.is_included(&tm.database, &tm.table) {
                    let enriched = self.enrich_table_map(&tm)?;
                    if let Some(e) = enriched {
                        self.stream
                            .as_mut()
                            .expect("stream")
                            .decoder_mut()
                            .put_table_map(Arc::new(e));
                    }
                }
            }
            EventData::Rows(rows) => self.handle_rows(&ev.header.timestamp, rows),
            EventData::Query(q) => {
                if q.is_transaction_control() || q.query.trim().is_empty() {
                    return Ok(());
                }
                // DDL: 스키마 캐시 무효화
                self.schemas.clear();
                // `USE` 없이 db.table 로 실행한 DDL 은 기본 DB 가 비어 있으므로
                // 서버가 기록한 Q_UPDATED_DB_NAMES 를 우선 사용
                let candidates: Vec<String> = if q.updated_databases.is_empty() {
                    vec![q.database.clone()]
                } else {
                    q.updated_databases.clone()
                };
                let db = candidates
                    .iter()
                    .find(|d| self.ddl_database_included(d))
                    .cloned();
                if let (true, Some(db)) = (self.config.include_ddl, db) {
                    let source = self.source_info(ev.header.timestamp, Some(&db), None, None);
                    self.queue.push_back(CdcMessage::Change(ChangeEvent {
                        op: OperationType::Ddl,
                        database: db,
                        table: String::new(),
                        before: None,
                        after: None,
                        query: Some(q.query),
                        gtid: source.gtid.clone(),
                        timestamp: ev.header.timestamp,
                        primary_key: Vec::new(),
                        source,
                    }));
                }
            }
            EventData::TransactionPayload(p) => match p.events {
                Some(events) => {
                    // 압축 payload 안의 이벤트는 압축 해제 시점에 한꺼번에 디코딩되어
                    // TABLE_MAP 보강 전에 rows 가 만들어진다. 보강한 TABLE_MAP 을 다시 붙인다.
                    let mut enriched: HashMap<u64, Arc<TableMapEvent>> = HashMap::new();
                    for mut inner in events {
                        match &mut inner.data {
                            EventData::TableMap(tm) if self.is_included(&tm.database, &tm.table) => {
                                if let Some(e) = self.enrich_table_map(tm)? {
                                    enriched.insert(e.table_id, Arc::new(e));
                                }
                            }
                            EventData::Rows(rows) => {
                                if let Some(tm) = enriched.get(&rows.table_id) {
                                    rebind_rows(rows, tm.clone());
                                }
                            }
                            _ => {}
                        }
                        self.handle_event(inner)?;
                    }
                }
                None => {
                    return Err(CdcError::Unsupported(format!(
                        "압축된 트랜잭션 payload ({:?}) 를 해석할 수 없습니다. `zstd` feature 를 켜고 빌드하거나 binlog_transaction_compression=OFF 로 설정하세요",
                        p.compression
                    )))
                }
            },
            _ => {}
        }
        Ok(())
    }

    /// TABLE_MAP 에 없는 정보(컬럼 이름, signedness, TEXT/BLOB 구분, ENUM 값)를 스키마로 보강
    fn enrich_table_map(&mut self, tm: &TableMapEvent) -> Result<Option<TableMapEvent>> {
        let needs = !tm.has_column_names
            || !tm.has_signedness
            || tm.primary_key.is_empty()
            || tm.columns.iter().any(|c| {
                (matches!(
                    c.real_type,
                    ct::BLOB | ct::TINY_BLOB | ct::MEDIUM_BLOB | ct::LONG_BLOB
                ) && c.collation.is_none())
                    || (c.real_type == ct::ENUM && c.enum_values.is_none())
                    || (c.real_type == ct::SET && c.set_values.is_none())
            });
        if !needs {
            return Ok(None);
        }
        let schema = match self.table_schema(&tm.database, &tm.table)? {
            Some(s) if s.columns.len() == tm.columns.len() => s,
            // 스키마가 바뀌었거나 테이블이 없어짐: 보강하지 않음
            _ => return Ok(None),
        };
        let mut e = tm.clone();
        for (col, sc) in e.columns.iter_mut().zip(schema.columns.iter()) {
            if !tm.has_column_names {
                col.name = Some(sc.name.clone());
            }
            if !tm.has_signedness {
                col.unsigned = sc.unsigned;
            }
            if col.is_text.is_none() {
                col.is_text = Some(sc.is_text());
            }
            if col.collation.is_none() && sc.charset.as_deref() == Some("binary") {
                col.collation = Some(crate::binlog::constants::BINARY_COLLATION);
            }
            if col.enum_values.is_none() {
                col.enum_values = sc.enum_values.clone();
            }
            if col.set_values.is_none() {
                col.set_values = sc.set_values.clone();
            }
        }
        if e.primary_key.is_empty() {
            for (i, sc) in schema.columns.iter().enumerate() {
                if sc.is_primary_key {
                    e.primary_key.push(i);
                    e.columns[i].is_primary_key = true;
                }
            }
        }
        Ok(Some(e))
    }

    fn source_info(
        &self,
        ts: u32,
        db: Option<&str>,
        table: Option<&str>,
        row: Option<u64>,
    ) -> SourceInfo {
        let stream = self.stream.as_ref().expect("stream");
        let pos = stream.position();
        let mut s = SourceInfo::new(self.config.server_id, pos.filename.clone());
        s.binlog_position = pos.position;
        s.gtid = stream.current_gtid().map(|g| g.to_string());
        s.ts_sec = ts;
        s.row = row;
        s.database = db.map(str::to_string);
        s.table = table.map(str::to_string);
        s
    }

    fn handle_rows(&mut self, ts: &u32, rows: RowsEvent) {
        let tm = rows.table.clone();
        if !self.is_included(&tm.database, &tm.table) {
            return;
        }
        let names: Vec<String> = (0..tm.columns.len()).map(|i| rows.column_name(i)).collect();
        let pk: Vec<String> = tm.primary_key.iter().map(|i| names[*i].clone()).collect();
        let to_data = |img: &Option<RowImage>| -> Option<RowData> {
            img.as_ref().map(|img| {
                img.iter()
                    .enumerate()
                    .filter_map(|(i, v)| v.clone().map(|v| (names[i].clone(), v)))
                    .collect()
            })
        };
        let op = match rows.kind {
            RowsKind::Write => OperationType::Insert,
            RowsKind::Update | RowsKind::PartialUpdate => OperationType::Update,
            RowsKind::Delete => OperationType::Delete,
        };
        for (i, change) in rows.rows.iter().enumerate() {
            let source = self.source_info(*ts, Some(&tm.database), Some(&tm.table), Some(i as u64));
            self.queue.push_back(CdcMessage::Change(ChangeEvent {
                op,
                database: tm.database.clone(),
                table: tm.table.clone(),
                before: to_data(&change.before),
                after: to_data(&change.after),
                query: None,
                gtid: source.gtid.clone(),
                timestamp: *ts,
                primary_key: pk.clone(),
                source,
            }));
        }
    }
}

/// 이미 디코딩된 rows 이벤트에 보강된 TABLE_MAP 을 연결 (컬럼 이름, PK, ENUM/SET 문자열)
fn rebind_rows(rows: &mut RowsEvent, table: Arc<TableMapEvent>) {
    for change in rows.rows.iter_mut() {
        for img in [change.before.as_mut(), change.after.as_mut()]
            .into_iter()
            .flatten()
        {
            for (i, v) in img.iter_mut().enumerate() {
                let Some(col) = table.columns.get(i) else {
                    continue;
                };
                match v {
                    Some(CellValue::Enum { index, value }) if value.is_none() => {
                        *value = col.enum_values.as_ref().map(|names| {
                            if *index == 0 {
                                String::new()
                            } else {
                                names.get(*index as usize - 1).cloned().unwrap_or_default()
                            }
                        });
                    }
                    Some(CellValue::Set { bits, values }) if values.is_none() => {
                        *values = col.set_values.as_ref().map(|names| {
                            names
                                .iter()
                                .enumerate()
                                .filter(|(i, _)| *i < 64 && *bits & (1 << i) != 0)
                                .map(|(_, n)| n.clone())
                                .collect()
                        });
                    }
                    _ => {}
                }
            }
        }
    }
    rows.table = table;
}

/// 텍스트 프로토콜 행 → RowData (스냅샷용). binlog 와 같은 CellValue 표현으로 맞춘다.
fn text_row_to_data(
    schema: &TableSchema,
    columns: &[crate::protocol::conn::Column],
    row: Row,
) -> Result<RowData> {
    let mut out = Vec::with_capacity(row.len());
    for (i, v) in row.into_iter().enumerate() {
        let name = columns.get(i).map(|c| c.name.clone()).unwrap_or_default();
        let sc = schema.columns.iter().find(|c| c.name == name);
        let value = match (v, sc) {
            (None, _) => CellValue::Null,
            (Some(bytes), Some(sc)) => text_to_cell(&bytes, sc)?,
            (Some(bytes), None) => CellValue::Bytes(bytes),
        };
        out.push((name, value));
    }
    Ok(out)
}

fn parse_err(sc: &SchemaColumn, text: &str) -> CdcError {
    CdcError::parse(format!(
        "snapshot: cannot parse {} value '{}' for column {}",
        sc.data_type, text, sc.name
    ))
}

fn text_to_cell(bytes: &[u8], sc: &SchemaColumn) -> Result<CellValue> {
    let text = || String::from_utf8_lossy(bytes).into_owned();
    let t = sc.data_type.as_str();
    Ok(match t {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" => {
            let s = text();
            if sc.unsigned {
                CellValue::UInt(s.parse().map_err(|_| parse_err(sc, &s))?)
            } else {
                CellValue::Int(s.parse().map_err(|_| parse_err(sc, &s))?)
            }
        }
        "float" => {
            let s = text();
            CellValue::Float(s.parse().map_err(|_| parse_err(sc, &s))?)
        }
        "double" | "real" => {
            let s = text();
            CellValue::Double(s.parse().map_err(|_| parse_err(sc, &s))?)
        }
        "decimal" | "numeric" => CellValue::Decimal(text()),
        "year" => {
            let s = text();
            CellValue::Year(s.parse().map_err(|_| parse_err(sc, &s))?)
        }
        "date" => {
            let s = text();
            let (y, m, d) = parse_date(&s).ok_or_else(|| parse_err(sc, &s))?;
            CellValue::Date {
                year: y,
                month: m,
                day: d,
            }
        }
        "datetime" => {
            let s = text();
            let (date, time) = s.split_once(' ').ok_or_else(|| parse_err(sc, &s))?;
            let (y, mo, d) = parse_date(date).ok_or_else(|| parse_err(sc, &s))?;
            let (_, h, mi, se, micros, fsp) = parse_time(time).ok_or_else(|| parse_err(sc, &s))?;
            CellValue::DateTime {
                year: y,
                month: mo,
                day: d,
                hour: h as u8,
                minute: mi,
                second: se,
                micros,
                fsp,
            }
        }
        "timestamp" => {
            // 세션 time_zone 을 UTC 로 설정했으므로 UTC 문자열
            let s = text();
            let (date, time) = s.split_once(' ').ok_or_else(|| parse_err(sc, &s))?;
            let (y, mo, d) = parse_date(date).ok_or_else(|| parse_err(sc, &s))?;
            let (_, h, mi, se, micros, fsp) = parse_time(time).ok_or_else(|| parse_err(sc, &s))?;
            let seconds = if y == 0 {
                0
            } else {
                days_from_civil(y as i64, mo as i64, d as i64) * 86_400
                    + h as i64 * 3600
                    + mi as i64 * 60
                    + se as i64
            };
            CellValue::Timestamp {
                seconds,
                micros,
                fsp,
            }
        }
        "time" => {
            let s = text();
            let (negative, hours, minutes, seconds, micros, fsp) =
                parse_time(&s).ok_or_else(|| parse_err(sc, &s))?;
            CellValue::Time {
                negative,
                hours,
                minutes,
                seconds,
                micros,
                fsp,
            }
        }
        "bit" => {
            let bits = sc
                .column_type
                .trim_start_matches("bit(")
                .trim_end_matches(')')
                .parse()
                .unwrap_or(bytes.len() as u16 * 8);
            CellValue::Bit {
                value: bytes.iter().fold(0u64, |acc, b| (acc << 8) | *b as u64),
                bits,
            }
        }
        "enum" => {
            let s = text();
            let index = sc
                .enum_values
                .as_ref()
                .and_then(|v| v.iter().position(|x| *x == s))
                .map(|i| i as u16 + 1)
                .unwrap_or(0);
            CellValue::Enum {
                index,
                value: Some(s),
            }
        }
        "set" => {
            let s = text();
            let parts: Vec<String> = if s.is_empty() {
                Vec::new()
            } else {
                s.split(',').map(str::to_string).collect()
            };
            let mut bits = 0u64;
            if let Some(names) = &sc.set_values {
                for p in &parts {
                    if let Some(i) = names.iter().position(|n| n == p) {
                        bits |= 1 << i;
                    }
                }
            }
            CellValue::Set {
                bits,
                values: Some(parts),
            }
        }
        "json" => {
            let s = text();
            CellValue::Json(json::parse(&s).map_err(|e| {
                CdcError::parse(format!("snapshot: invalid JSON in {}: {}", sc.name, e))
            })?)
        }
        "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring"
        | "multipolygon" | "geometrycollection" | "geomcollection" => {
            CellValue::Geometry(bytes.to_vec())
        }
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
            CellValue::Bytes(bytes.to_vec())
        }
        _ => {
            if sc.charset.as_deref() == Some("binary") {
                CellValue::Bytes(bytes.to_vec())
            } else {
                match std::str::from_utf8(bytes) {
                    Ok(s) => CellValue::String(s.to_string()),
                    Err(_) => CellValue::Bytes(bytes.to_vec()),
                }
            }
        }
    })
}

/// "YYYY-MM-DD"
fn parse_date(s: &str) -> Option<(u16, u8, u8)> {
    let mut it = s.split('-');
    let y = it.next()?.parse().ok()?;
    let m = it.next()?.parse().ok()?;
    let d = it.next()?.parse().ok()?;
    Some((y, m, d))
}

/// "[-]HHH:MM:SS[.ffffff]" → (negative, h, m, s, micros, fsp)
fn parse_time(s: &str) -> Option<(bool, u32, u8, u8, u32, u8)> {
    let (negative, s) = match s.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, s),
    };
    let (hms, frac) = match s.split_once('.') {
        Some((a, b)) => (a, Some(b)),
        None => (s, None),
    };
    let mut it = hms.split(':');
    let h = it.next()?.parse().ok()?;
    let m = it.next()?.parse().ok()?;
    let sec = it.next()?.parse().ok()?;
    let (micros, fsp) = match frac {
        Some(f) => {
            let fsp = f.len().min(6) as u8;
            let mut digits = f[..fsp as usize].to_string();
            while digits.len() < 6 {
                digits.push('0');
            }
            (digits.parse().ok()?, fsp)
        }
        None => (0, 0),
    };
    Some((negative, h, m, sec, micros, fsp))
}

/// (y, m, d) → epoch 이후 일수 (Howard Hinnant 의 days_from_civil)
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// 현재 binlog 위치와 GTID 를 조회 (편의 함수)
pub fn server_position(opts: &ConnectOptions) -> Result<(BinlogPosition, GtidSet)> {
    let mut conn = Connection::connect(opts)?;
    let r = current_position(&mut conn);
    conn.close();
    r
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binlog::value::epoch_to_civil;

    fn engine(databases: &[&str], tables: Option<&[&str]>) -> CdcEngine {
        CdcEngine::new(CdcConfig {
            databases: databases.iter().map(|s| s.to_string()).collect(),
            tables: tables.map(|t| t.iter().map(|s| s.to_string()).collect()),
            ..Default::default()
        })
    }

    #[test]
    fn table_filter() {
        let e = engine(&[], None);
        assert!(e.is_included("app", "users"));
        assert!(!e.is_included("mysql", "user"));

        let e = engine(&["app"], Some(&["users", "other.t"]));
        assert!(e.is_included("app", "users"));
        assert!(!e.is_included("app", "orders"));
        assert!(!e.is_included("other", "t"));
    }

    #[test]
    fn enum_parsing() {
        assert_eq!(
            parse_enum_values("enum('a','b''c','d,e')"),
            vec!["a", "b'c", "d,e"]
        );
        assert_eq!(parse_enum_values("set('x')"), vec!["x"]);
    }

    #[test]
    fn time_parsing() {
        assert_eq!(
            parse_time("-838:59:59.5"),
            Some((true, 838, 59, 59, 500_000, 1))
        );
        assert_eq!(parse_time("01:02:03"), Some((false, 1, 2, 3, 0, 0)));
        let days = days_from_civil(2024, 2, 29);
        assert_eq!(epoch_to_civil(days * 86_400), (2024, 2, 29, 0, 0, 0));
    }

    fn col(data_type: &str, column_type: &str) -> SchemaColumn {
        SchemaColumn {
            name: "c".into(),
            data_type: data_type.into(),
            column_type: column_type.into(),
            charset: None,
            nullable: true,
            is_primary_key: false,
            unsigned: column_type.contains("unsigned"),
            enum_values: (data_type == "enum").then(|| parse_enum_values(column_type)),
            set_values: (data_type == "set").then(|| parse_enum_values(column_type)),
        }
    }

    #[test]
    fn text_conversion_matches_binlog_representation() {
        assert_eq!(
            text_to_cell(b"18446744073709551615", &col("bigint", "bigint unsigned")).unwrap(),
            CellValue::UInt(u64::MAX)
        );
        assert_eq!(
            text_to_cell(b"2023-11-14 22:13:20", &col("timestamp", "timestamp")).unwrap(),
            CellValue::Timestamp {
                seconds: 1_700_000_000,
                micros: 0,
                fsp: 0
            }
        );
        assert_eq!(
            text_to_cell(b"b", &col("enum", "enum('a','b')")).unwrap(),
            CellValue::Enum {
                index: 2,
                value: Some("b".into())
            }
        );
        assert_eq!(
            text_to_cell(b"x,z", &col("set", "set('x','y','z')")).unwrap(),
            CellValue::Set {
                bits: 0b101,
                values: Some(vec!["x".into(), "z".into()])
            }
        );
        assert_eq!(
            text_to_cell(br#"{"a": [1]}"#, &col("json", "json"))
                .unwrap()
                .to_string(),
            r#"{"a":[1]}"#
        );
    }
}
