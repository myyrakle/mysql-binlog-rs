//! Binlog 이벤트 정의와 디코더
//!
//! 이벤트 = 공통 헤더(19바이트) + post-header + body + [CRC32 체크섬 4바이트]
//!
//! ```text
//! timestamp  u32   이벤트 생성 시각 (epoch 초)
//! type_code  u8
//! server_id  u32
//! event_size u32   헤더 포함 전체 길이
//! log_pos    u32   다음 이벤트 위치 (파일 내 offset)
//! flags      u16
//! ```
//!
//! `EventDecoder` 는 FORMAT_DESCRIPTION 이벤트로 post-header 길이와 체크섬 알고리즘을 배우고,
//! TABLE_MAP 이벤트를 table_id 별로 캐시하여 이후 rows 이벤트 해석에 사용한다.

use super::constants::{event_flags, ChecksumAlg, EventType, CHECKSUM_LEN, EVENT_HEADER_LEN};
use super::rows::{RowsEvent, RowsEventHeader, RowsKind};
use super::table_map::TableMapEvent;
use crate::buf::Reader;
use crate::crypto::crc32::crc32;
use crate::error::{CdcError, Result};
use crate::gtid::{Gtid, GtidSet, Uuid};
use crate::protocol::conn::parse_version;
use std::collections::HashMap;
use std::sync::Arc;

/// 공통 이벤트 헤더
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventHeader {
    pub timestamp: u32,
    pub event_type: EventType,
    pub server_id: u32,
    pub event_size: u32,
    /// 이 이벤트 다음 위치. 0 이면 (가짜 이벤트 등) 위치 정보 없음.
    pub log_pos: u32,
    pub flags: u16,
}

impl EventHeader {
    pub fn parse(data: &[u8]) -> Result<Self> {
        if data.len() < EVENT_HEADER_LEN {
            return Err(CdcError::parse(format!(
                "event too short for header: {} bytes",
                data.len()
            )));
        }
        let mut r = Reader::new(data);
        Ok(EventHeader {
            timestamp: r.u32()?,
            event_type: EventType::from_u8(r.u8()?),
            server_id: r.u32()?,
            event_size: r.u32()?,
            log_pos: r.u32()?,
            flags: r.u16()?,
        })
    }

    pub fn is_artificial(&self) -> bool {
        self.flags & event_flags::LOG_EVENT_ARTIFICIAL_F != 0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FormatDescriptionEvent {
    pub binlog_version: u16,
    pub server_version: String,
    pub create_timestamp: u32,
    pub header_length: u8,
    /// 이벤트 타입별 post-header 길이 (index = type_code - 1)
    pub post_header_lengths: Vec<u8>,
    /// None 이면 체크섬을 모르는(5.6.1 이전) 서버
    pub checksum_alg: Option<ChecksumAlg>,
}

impl FormatDescriptionEvent {
    /// `data` 는 헤더 뒤 전체 (체크섬 포함)
    fn parse(data: &[u8]) -> Result<Self> {
        let mut r = Reader::new(data);
        let binlog_version = r.u16()?;
        let sv = r.take(50)?;
        let server_version =
            String::from_utf8_lossy(sv.split(|b| *b == 0).next().unwrap_or(&[])).into_owned();
        let create_timestamp = r.u32()?;
        let header_length = r.u8()?;
        let rest = r.rest();

        // 5.6.1 이상(및 MariaDB 5.3 이상)은 끝에 체크섬 알고리즘(1) + CRC(4) 가 붙는다
        let (major, minor, patch) = parse_version(&server_version);
        let has_checksum_alg =
            (major, minor, patch) >= (5, 6, 1) || server_version.to_lowercase().contains("mariadb");

        let (post_header_lengths, checksum_alg) = if has_checksum_alg && rest.len() >= 5 {
            let alg_byte = rest[rest.len() - 5];
            (
                rest[..rest.len() - 5].to_vec(),
                Some(ChecksumAlg::from_u8(alg_byte).unwrap_or(ChecksumAlg::Off)),
            )
        } else {
            (rest.to_vec(), None)
        };

        Ok(FormatDescriptionEvent {
            binlog_version,
            server_version,
            create_timestamp,
            header_length,
            post_header_lengths,
            checksum_alg,
        })
    }

    pub fn post_header_len(&self, t: EventType) -> Option<u8> {
        let code = t.as_u8() as usize;
        if code == 0 {
            return None;
        }
        self.post_header_lengths.get(code - 1).copied()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RotateEvent {
    pub position: u64,
    pub next_binlog: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryEvent {
    pub thread_id: u32,
    pub exec_time: u32,
    pub error_code: u16,
    pub database: String,
    pub query: String,
    pub status_vars: Vec<u8>,
    /// Q_CHARSET_CODE 의 client 문자셋 collation
    pub charset_client: Option<u16>,
    /// Q_TIME_ZONE_CODE
    pub time_zone: Option<String>,
    /// Q_UPDATED_DB_NAMES
    pub updated_databases: Vec<String>,
    /// Q_SQL_MODE_CODE
    pub sql_mode: Option<u64>,
}

impl QueryEvent {
    /// 트랜잭션 제어문 여부 (BEGIN / COMMIT / ROLLBACK / XA ...)
    pub fn is_transaction_control(&self) -> bool {
        let q = self.query.trim().to_ascii_uppercase();
        q == "BEGIN"
            || q == "COMMIT"
            || q == "ROLLBACK"
            || q.starts_with("XA ")
            || q.starts_with("SAVEPOINT")
            || q.starts_with("ROLLBACK TO")
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GtidEvent {
    pub flags: u8,
    pub sid: Uuid,
    pub gno: u64,
    pub anonymous: bool,
    pub last_committed: Option<i64>,
    pub sequence_number: Option<i64>,
    /// 마이크로초 단위 epoch
    pub immediate_commit_timestamp: Option<u64>,
    pub original_commit_timestamp: Option<u64>,
    pub transaction_length: Option<u64>,
    pub immediate_server_version: Option<u32>,
    pub original_server_version: Option<u32>,
}

impl GtidEvent {
    pub fn gtid(&self) -> Option<Gtid> {
        if self.anonymous {
            None
        } else {
            Some(Gtid {
                sid: self.sid,
                gno: self.gno,
            })
        }
    }

    fn parse(data: &[u8], anonymous: bool) -> Result<Self> {
        let mut r = Reader::new(data);
        let flags = r.u8()?;
        let mut sid = [0u8; 16];
        sid.copy_from_slice(r.take(16)?);
        let gno = r.u64()?;

        let mut ev = GtidEvent {
            flags,
            sid: Uuid(sid),
            gno,
            anonymous,
            last_committed: None,
            sequence_number: None,
            immediate_commit_timestamp: None,
            original_commit_timestamp: None,
            transaction_length: None,
            immediate_server_version: None,
            original_server_version: None,
        };

        // logical clock (5.7+)
        const LOGICAL_TIMESTAMP_TYPECODE: u8 = 2;
        if r.remaining() >= 17 && r.peek_u8() == Some(LOGICAL_TIMESTAMP_TYPECODE) {
            r.u8()?;
            ev.last_committed = Some(r.i64()?);
            ev.sequence_number = Some(r.i64()?);
        }
        // commit timestamp (8.0.1+): 7바이트, 최상위 비트가 1 이면 original 값이 따로 있음
        if r.remaining() >= 7 {
            const ENCODED_FLAG: u64 = 1 << 55;
            let immediate = r.uint_le(7)?;
            if immediate & ENCODED_FLAG != 0 {
                ev.immediate_commit_timestamp = Some(immediate & !ENCODED_FLAG);
                ev.original_commit_timestamp = Some(r.uint_le(7)?);
            } else {
                ev.immediate_commit_timestamp = Some(immediate);
                ev.original_commit_timestamp = Some(immediate);
            }
        }
        if !r.is_empty() {
            ev.transaction_length = Some(r.lenenc_int()?);
        }
        if r.remaining() >= 4 {
            const ENCODED_FLAG: u32 = 1 << 31;
            let immediate = r.u32()?;
            if immediate & ENCODED_FLAG != 0 {
                ev.immediate_server_version = Some(immediate & !ENCODED_FLAG);
                ev.original_server_version = Some(r.u32()?);
            } else {
                ev.immediate_server_version = Some(immediate);
                ev.original_server_version = Some(immediate);
            }
        }
        Ok(ev)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XaPrepareEvent {
    pub one_phase: bool,
    pub format_id: i32,
    pub gtrid: Vec<u8>,
    pub bqual: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PayloadCompression {
    Zstd,
    None,
    Other(u64),
}

#[derive(Debug, Clone)]
pub struct TransactionPayloadEvent {
    pub compression: PayloadCompression,
    pub payload_size: u64,
    pub uncompressed_size: u64,
    /// 압축되지 않은 payload 의 내부 이벤트들. ZSTD 압축이면 `None`.
    pub events: Option<Vec<BinlogEvent>>,
    pub raw_payload: Vec<u8>,
}

/// 이벤트 데이터
#[derive(Debug, Clone)]
pub enum EventData {
    FormatDescription(FormatDescriptionEvent),
    Rotate(RotateEvent),
    Query(QueryEvent),
    Xid {
        xid: u64,
    },
    TableMap(Arc<TableMapEvent>),
    Rows(RowsEvent),
    Gtid(GtidEvent),
    PreviousGtids(GtidSet),
    RowsQuery {
        query: String,
    },
    /// HEARTBEAT (v1/v2): 서버가 보낸 생존 신호. 현재 binlog 파일 이름과 위치.
    Heartbeat {
        log_file: String,
        log_pos: Option<u64>,
    },
    IntVar {
        kind: u8,
        value: u64,
    },
    Rand {
        seed1: u64,
        seed2: u64,
    },
    XaPrepare(XaPrepareEvent),
    TransactionPayload(TransactionPayloadEvent),
    Incident {
        kind: u16,
        message: String,
    },
    Stop,
    /// 해석하지 않는 이벤트 (body 원본)
    Other(Vec<u8>),
}

/// 디코딩된 binlog 이벤트
#[derive(Debug, Clone)]
pub struct BinlogEvent {
    pub header: EventHeader,
    pub data: EventData,
}

/// 상태를 가진 이벤트 디코더
#[derive(Debug, Clone)]
pub struct EventDecoder {
    fde: Option<FormatDescriptionEvent>,
    checksum: ChecksumAlg,
    verify_checksum: bool,
    table_maps: HashMap<u64, Arc<TableMapEvent>>,
}

impl Default for EventDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl EventDecoder {
    pub fn new() -> Self {
        EventDecoder {
            fde: None,
            checksum: ChecksumAlg::Off,
            verify_checksum: true,
            table_maps: HashMap::new(),
        }
    }

    /// FORMAT_DESCRIPTION 이전 이벤트(스트림 첫 ROTATE)를 위해 체크섬 알고리즘을 미리 지정
    pub fn set_checksum(&mut self, alg: ChecksumAlg) {
        self.checksum = alg;
    }

    pub fn checksum(&self) -> ChecksumAlg {
        self.checksum
    }

    pub fn set_verify_checksum(&mut self, verify: bool) {
        self.verify_checksum = verify;
    }

    pub fn format_description(&self) -> Option<&FormatDescriptionEvent> {
        self.fde.as_ref()
    }

    pub fn table_map(&self, table_id: u64) -> Option<&Arc<TableMapEvent>> {
        self.table_maps.get(&table_id)
    }

    /// TABLE_MAP 캐시 직접 갱신 (외부 스키마 정보로 컬럼 이름 등을 보강할 때)
    pub fn put_table_map(&mut self, tm: Arc<TableMapEvent>) {
        self.table_maps.insert(tm.table_id, tm);
    }

    fn post_header_len(&self, t: EventType) -> Option<usize> {
        self.fde
            .as_ref()
            .and_then(|f| f.post_header_len(t))
            .map(|v| v as usize)
    }

    fn table_id_len(&self, t: EventType) -> usize {
        match self.post_header_len(t) {
            Some(6) => 4,
            _ => 6,
        }
    }

    /// 이벤트 하나(헤더 포함 원시 바이트) 디코딩
    pub fn decode(&mut self, raw: &[u8]) -> Result<BinlogEvent> {
        let header = EventHeader::parse(raw)?;
        if header.event_size as usize != raw.len() {
            return Err(CdcError::parse(format!(
                "event size mismatch: header says {}, got {} bytes ({:?})",
                header.event_size,
                raw.len(),
                header.event_type
            )));
        }

        if header.event_type == EventType::FormatDescription {
            let fde = FormatDescriptionEvent::parse(&raw[EVENT_HEADER_LEN..])?;
            // FDE 는 체크섬 알고리즘이 OFF 여도 4바이트 자리를 가진다
            if fde.checksum_alg == Some(ChecksumAlg::Crc32) {
                self.verify(raw)?;
            }
            self.checksum = fde.checksum_alg.unwrap_or(ChecksumAlg::Off);
            // 새 FDE = 새 binlog 파일 (또는 재연결): 이전 table_id 는 무효
            self.table_maps.clear();
            self.fde = Some(fde.clone());
            return Ok(BinlogEvent {
                header,
                data: EventData::FormatDescription(fde),
            });
        }

        let trailer = self.checksum.trailer_len();
        if raw.len() < EVENT_HEADER_LEN + trailer {
            return Err(CdcError::parse("event shorter than header + checksum"));
        }
        if self.checksum == ChecksumAlg::Crc32 {
            self.verify(raw)?;
        }
        let body = &raw[EVENT_HEADER_LEN..raw.len() - trailer];
        let data = self.decode_body(&header, body)?;
        Ok(BinlogEvent { header, data })
    }

    fn verify(&self, raw: &[u8]) -> Result<()> {
        if !self.verify_checksum || raw.len() < EVENT_HEADER_LEN + CHECKSUM_LEN {
            return Ok(());
        }
        let split = raw.len() - CHECKSUM_LEN;
        let expected =
            u32::from_le_bytes([raw[split], raw[split + 1], raw[split + 2], raw[split + 3]]);
        // 서버는 쓰는 중인 binlog 의 FDE 에 IN_USE 플래그를 켜 두지만, 체크섬은 플래그를 끈 상태로
        // 계산한다 (sql/log_event.cc event_checksum_test)
        const FLAGS_OFFSET: usize = 17;
        let actual = if raw[4] == EventType::FormatDescription.as_u8()
            && raw[FLAGS_OFFSET] & event_flags::LOG_EVENT_BINLOG_IN_USE_F as u8 != 0
        {
            let mut copy = raw[..split].to_vec();
            copy[FLAGS_OFFSET] &= !(event_flags::LOG_EVENT_BINLOG_IN_USE_F as u8);
            crc32(&copy)
        } else {
            crc32(&raw[..split])
        };
        if expected != actual {
            return Err(CdcError::ChecksumMismatch { expected, actual });
        }
        Ok(())
    }

    fn decode_body(&mut self, header: &EventHeader, body: &[u8]) -> Result<EventData> {
        let mut r = Reader::new(body);
        let t = header.event_type;
        Ok(match t {
            EventType::Rotate => {
                let position = if self.post_header_len(t).unwrap_or(8) >= 8 {
                    r.u64()?
                } else {
                    4
                };
                EventData::Rotate(RotateEvent {
                    position,
                    next_binlog: String::from_utf8_lossy(r.rest()).into_owned(),
                })
            }
            EventType::Query => EventData::Query(self.parse_query(body)?),
            EventType::Xid => EventData::Xid { xid: r.u64()? },
            EventType::TableMap => {
                let tm = Arc::new(TableMapEvent::parse(body, self.table_id_len(t))?);
                self.table_maps.insert(tm.table_id, tm.clone());
                EventData::TableMap(tm)
            }
            t if t.is_rows_event() => {
                let (kind, version) = RowsKind::from_event_type(t).expect("rows event");
                let rh = RowsEventHeader::parse(&mut r, kind, version, self.table_id_len(t))?;
                let table = self.table_maps.get(&rh.table_id).cloned().ok_or_else(|| {
                    CdcError::InvalidEvent(format!(
                        "rows event for unknown table_id {} (TABLE_MAP 이벤트를 받지 못함)",
                        rh.table_id
                    ))
                })?;
                EventData::Rows(RowsEvent::parse_body(rh, &mut r, table)?)
            }
            EventType::Gtid => EventData::Gtid(GtidEvent::parse(body, false)?),
            EventType::AnonymousGtid => EventData::Gtid(GtidEvent::parse(body, true)?),
            EventType::PreviousGtids => EventData::PreviousGtids(GtidSet::decode(body)?),
            EventType::RowsQuery => {
                // 첫 바이트는 (잘린) 길이, 실제 쿼리는 나머지 전체
                r.u8()?;
                EventData::RowsQuery {
                    query: String::from_utf8_lossy(r.rest()).into_owned(),
                }
            }
            EventType::Heartbeat => EventData::Heartbeat {
                log_file: String::from_utf8_lossy(body).into_owned(),
                log_pos: None,
            },
            EventType::HeartbeatV2 => parse_heartbeat_v2(body)?,
            EventType::Intvar => EventData::IntVar {
                kind: r.u8()?,
                value: r.u64()?,
            },
            EventType::Rand => EventData::Rand {
                seed1: r.u64()?,
                seed2: r.u64()?,
            },
            EventType::XaPrepare => {
                let one_phase = r.u8()? != 0;
                let format_id = r.u32()? as i32;
                let gtrid_len = r.u32()? as usize;
                let bqual_len = r.u32()? as usize;
                EventData::XaPrepare(XaPrepareEvent {
                    one_phase,
                    format_id,
                    gtrid: r.take(gtrid_len)?.to_vec(),
                    bqual: r.take(bqual_len)?.to_vec(),
                })
            }
            EventType::TransactionPayload => {
                EventData::TransactionPayload(self.parse_payload(body)?)
            }
            EventType::Incident => {
                let kind = r.u16()?;
                let len = r.u8()? as usize;
                EventData::Incident {
                    kind,
                    message: String::from_utf8_lossy(r.take(len)?).into_owned(),
                }
            }
            EventType::Stop => EventData::Stop,
            _ => EventData::Other(body.to_vec()),
        })
    }

    fn parse_query(&self, body: &[u8]) -> Result<QueryEvent> {
        let mut r = Reader::new(body);
        let thread_id = r.u32()?;
        let exec_time = r.u32()?;
        let db_len = r.u8()? as usize;
        let error_code = r.u16()?;
        let post_len = self.post_header_len(EventType::Query).unwrap_or(13);
        let status_len = if post_len >= 13 { r.u16()? as usize } else { 0 };
        // 알 수 없는 추가 post-header 필드 건너뛰기
        if post_len > 13 {
            r.skip(post_len - 13)?;
        }
        let status_vars = r.take(status_len)?.to_vec();
        let database = String::from_utf8_lossy(r.take(db_len)?).into_owned();
        r.u8()?; // NUL
        let query = String::from_utf8_lossy(r.rest()).into_owned();

        let mut ev = QueryEvent {
            thread_id,
            exec_time,
            error_code,
            database,
            query,
            status_vars,
            charset_client: None,
            time_zone: None,
            updated_databases: Vec::new(),
            sql_mode: None,
        };
        // status var 파싱은 정보 제공용이므로 실패해도 이벤트는 유지
        let _ = parse_query_status_vars(&mut ev);
        Ok(ev)
    }

    fn parse_payload(&mut self, body: &[u8]) -> Result<TransactionPayloadEvent> {
        let mut r = Reader::new(body);
        let mut compression = PayloadCompression::None;
        let mut payload_size = 0;
        let mut uncompressed_size = 0;
        loop {
            let field = r.lenenc_int()?;
            if field == 0 {
                break; // header end mark
            }
            let len = r.lenenc_int()? as usize;
            let mut v = Reader::new(r.take(len)?);
            match field {
                1 => payload_size = v.lenenc_int()?,
                2 => {
                    compression = match v.lenenc_int()? {
                        0 => PayloadCompression::Zstd,
                        255 => PayloadCompression::None,
                        other => PayloadCompression::Other(other),
                    }
                }
                3 => uncompressed_size = v.lenenc_int()?,
                _ => {}
            }
        }
        let raw_payload = r.rest().to_vec();

        let plain: Option<std::borrow::Cow<[u8]>> = match compression {
            PayloadCompression::None => Some(std::borrow::Cow::Borrowed(&raw_payload)),
            #[cfg(feature = "zstd")]
            PayloadCompression::Zstd => Some(std::borrow::Cow::Owned(zstd_decompress(
                &raw_payload,
                uncompressed_size,
            )?)),
            _ => None,
        };
        let events = match plain {
            Some(data) => {
                // 내부 이벤트에는 체크섬이 없다
                let saved = self.checksum;
                self.checksum = ChecksumAlg::Off;
                let res = self.decode_many(&data);
                self.checksum = saved;
                Some(res?)
            }
            None => None,
        };

        Ok(TransactionPayloadEvent {
            compression,
            payload_size,
            uncompressed_size,
            events,
            raw_payload,
        })
    }

    /// 연속된 이벤트 바이트열 디코딩
    pub fn decode_many(&mut self, mut data: &[u8]) -> Result<Vec<BinlogEvent>> {
        let mut out = Vec::new();
        while !data.is_empty() {
            let h = EventHeader::parse(data)?;
            let size = h.event_size as usize;
            if size < EVENT_HEADER_LEN || size > data.len() {
                return Err(CdcError::parse("truncated embedded event"));
            }
            out.push(self.decode(&data[..size])?);
            data = &data[size..];
        }
        Ok(out)
    }
}

/// ZSTD 압축 해제. MySQL 은 트랜잭션 하나를 하나의 프레임으로 압축하지만, 여러 프레임이
/// 이어져 있어도 모두 풀어서 이어 붙인다.
#[cfg(feature = "zstd")]
fn zstd_decompress(data: &[u8], size_hint: u64) -> Result<Vec<u8>> {
    use ruzstd::decoding::StreamingDecoder;
    use std::io::Read;

    let mut out = Vec::with_capacity(size_hint.min(64 * 1024 * 1024) as usize);
    let mut input = data;
    while !input.is_empty() {
        let mut decoder = StreamingDecoder::new(&mut input)
            .map_err(|e| CdcError::parse(format!("zstd frame header: {}", e)))?;
        decoder
            .read_to_end(&mut out)
            .map_err(|e| CdcError::parse(format!("zstd decompression: {}", e)))?;
    }
    if size_hint != 0 && out.len() as u64 != size_hint {
        return Err(CdcError::parse(format!(
            "zstd payload size mismatch: expected {}, got {}",
            size_hint,
            out.len()
        )));
    }
    Ok(out)
}

fn parse_heartbeat_v2(body: &[u8]) -> Result<EventData> {
    let mut r = Reader::new(body);
    let mut log_file = String::new();
    let mut log_pos = None;
    while !r.is_empty() {
        let field = r.lenenc_int()?;
        if field == 0 {
            break;
        }
        let len = r.lenenc_int()? as usize;
        let v = r.take(len)?;
        match field {
            1 => log_file = String::from_utf8_lossy(v).into_owned(),
            2 => log_pos = Some(Reader::new(v).lenenc_int()?),
            _ => {}
        }
    }
    Ok(EventData::Heartbeat { log_file, log_pos })
}

/// QUERY 이벤트 status variables 중 일부 해석 (sql/log_event.cc 의 순서/길이)
fn parse_query_status_vars(ev: &mut QueryEvent) -> Result<()> {
    let data = ev.status_vars.clone();
    let mut r = Reader::new(&data);
    while !r.is_empty() {
        let code = r.u8()?;
        match code {
            0 => r.skip(4)?, // Q_FLAGS2_CODE
            1 => ev.sql_mode = Some(r.u64()?),
            2 => {
                // Q_CATALOG_CODE (구형): len + str + NUL
                let n = r.u8()? as usize;
                r.skip(n + 1)?;
            }
            3 => r.skip(4)?, // Q_AUTO_INCREMENT
            4 => {
                // Q_CHARSET_CODE: client, connection, server (각 2바이트)
                ev.charset_client = Some(r.u16()?);
                r.skip(4)?;
            }
            5 => {
                let n = r.u8()? as usize;
                ev.time_zone = Some(String::from_utf8_lossy(r.take(n)?).into_owned());
            }
            6 => {
                let n = r.u8()? as usize; // Q_CATALOG_NZ_CODE
                r.skip(n)?;
            }
            7 => r.skip(2)?,  // Q_LC_TIME_NAMES_CODE
            8 => r.skip(2)?,  // Q_CHARSET_DATABASE_CODE
            9 => r.skip(8)?,  // Q_TABLE_MAP_FOR_UPDATE_CODE
            10 => r.skip(4)?, // Q_MASTER_DATA_WRITTEN_CODE
            11 => {
                // Q_INVOKER: user, host
                let n = r.u8()? as usize;
                r.skip(n)?;
                let n = r.u8()? as usize;
                r.skip(n)?;
            }
            12 => {
                // Q_UPDATED_DB_NAMES
                let count = r.u8()?;
                const OVER_MAX_DBS_IN_EVENT_MTS: u8 = 254;
                if count != OVER_MAX_DBS_IN_EVENT_MTS {
                    for _ in 0..count {
                        ev.updated_databases.push(r.null_terminated_string());
                    }
                }
            }
            13 => r.skip(3)?,  // Q_MICROSECONDS
            14 => r.skip(16)?, // Q_COMMIT_TS (미사용)
            15 => r.skip(16)?, // Q_COMMIT_TS2 (미사용)
            16 => r.skip(1)?,  // Q_EXPLICIT_DEFAULTS_FOR_TIMESTAMP
            17 => r.skip(8)?,  // Q_DDL_LOGGED_WITH_XID
            18 => r.skip(2)?,  // Q_DEFAULT_COLLATION_FOR_UTF8MB4
            19 => r.skip(1)?,  // Q_SQL_REQUIRE_PRIMARY_KEY
            20 => r.skip(1)?,  // Q_DEFAULT_TABLE_ENCRYPTION
            // 모르는 코드: 길이를 알 수 없으므로 중단
            _ => break,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buf::WriteExt;

    /// 헤더 + body (+ 체크섬) 조립
    pub(crate) fn build_event(t: EventType, log_pos: u32, body: &[u8], crc: bool) -> Vec<u8> {
        let size = EVENT_HEADER_LEN + body.len() + if crc { 4 } else { 0 };
        let mut e = Vec::new();
        e.put_u32(1_700_000_000);
        e.put_u8(t.as_u8());
        e.put_u32(1);
        e.put_u32(size as u32);
        e.put_u32(log_pos);
        e.put_u16(0);
        e.extend_from_slice(body);
        if crc {
            let c = crc32(&e);
            e.put_u32(c);
        }
        e
    }

    pub(crate) fn fde_body(alg: u8) -> Vec<u8> {
        let mut b = Vec::new();
        b.put_u16(4);
        let mut sv = b"8.0.36".to_vec();
        sv.resize(50, 0);
        b.extend_from_slice(&sv);
        b.put_u32(0);
        b.put_u8(19);
        // MySQL 8.0 post-header lengths (41 개)
        let phl: [u8; 41] = [
            0, 13, 0, 8, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 98, 0, 0, 0, 8, 0, 0, 0, 8, 8, 8, 2, 0, 0,
            0, 10, 10, 10, 42, 42, 0, 18, 52, 0, 10, 40, 0,
        ];
        b.extend_from_slice(&phl);
        b.put_u8(alg);
        b
    }

    #[test]
    fn decodes_fde_and_verifies_checksums() {
        let mut d = EventDecoder::new();
        let fde = build_event(EventType::FormatDescription, 126, &fde_body(1), true);
        let ev = d.decode(&fde).unwrap();
        match ev.data {
            EventData::FormatDescription(f) => {
                assert_eq!(f.server_version, "8.0.36");
                assert_eq!(f.checksum_alg, Some(ChecksumAlg::Crc32));
                assert_eq!(f.post_header_len(EventType::TableMap), Some(8));
            }
            other => panic!("{:?}", other),
        }
        assert_eq!(d.checksum(), ChecksumAlg::Crc32);

        let mut xid = Vec::new();
        xid.put_u64(99);
        let mut ev = build_event(EventType::Xid, 200, &xid, true);
        match d.decode(&ev).unwrap().data {
            EventData::Xid { xid } => assert_eq!(xid, 99),
            other => panic!("{:?}", other),
        }
        // 1비트 손상 → 체크섬 에러
        ev[20] ^= 1;
        assert!(matches!(
            d.decode(&ev),
            Err(CdcError::ChecksumMismatch { .. })
        ));
    }

    #[test]
    fn fde_checksum_ignores_in_use_flag() {
        let mut fde = build_event(EventType::FormatDescription, 126, &fde_body(1), true);
        // 체크섬 계산 후 IN_USE 플래그를 켬 (서버가 쓰는 중인 파일과 동일한 상태)
        fde[17] |= 0x01;
        assert!(EventDecoder::new().decode(&fde).is_ok());
    }

    #[test]
    fn decodes_query_and_rotate() {
        let mut d = EventDecoder::new();
        d.decode(&build_event(
            EventType::FormatDescription,
            0,
            &fde_body(0),
            true,
        ))
        .unwrap();
        assert_eq!(d.checksum(), ChecksumAlg::Off);

        let mut q = Vec::new();
        q.put_u32(7);
        q.put_u32(0);
        q.put_u8(6);
        q.put_u16(0);
        let mut status = Vec::new();
        status.put_u8(4);
        status.put_u16(255);
        status.put_u16(255);
        status.put_u16(255);
        status.put_u8(12);
        status.put_u8(1);
        status.extend_from_slice(b"testdb\0");
        q.put_u16(status.len() as u16);
        q.extend_from_slice(&status);
        q.extend_from_slice(b"testdb\0");
        q.extend_from_slice(b"CREATE TABLE t (id INT)");
        match d
            .decode(&build_event(EventType::Query, 300, &q, false))
            .unwrap()
            .data
        {
            EventData::Query(q) => {
                assert_eq!(q.database, "testdb");
                assert_eq!(q.query, "CREATE TABLE t (id INT)");
                assert_eq!(q.charset_client, Some(255));
                assert_eq!(q.updated_databases, vec!["testdb".to_string()]);
                assert!(!q.is_transaction_control());
            }
            other => panic!("{:?}", other),
        }

        let mut rot = Vec::new();
        rot.put_u64(4);
        rot.extend_from_slice(b"mysql-bin.000002");
        match d
            .decode(&build_event(EventType::Rotate, 0, &rot, false))
            .unwrap()
            .data
        {
            EventData::Rotate(r) => {
                assert_eq!(r.position, 4);
                assert_eq!(r.next_binlog, "mysql-bin.000002");
            }
            other => panic!("{:?}", other),
        }
    }

    #[test]
    fn decodes_gtid_event() {
        let mut d = EventDecoder::new();
        let mut b = Vec::new();
        b.put_u8(1);
        b.extend_from_slice(&[0x11; 16]);
        b.put_u64(42);
        b.put_u8(2);
        b.extend_from_slice(&5i64.to_le_bytes());
        b.extend_from_slice(&6i64.to_le_bytes());
        let ts: u64 = 1_700_000_000_000_000;
        b.extend_from_slice(&ts.to_le_bytes()[..7]);
        b.put_lenenc_int(300);
        b.put_u32(80036);
        match d
            .decode(&build_event(EventType::Gtid, 500, &b, false))
            .unwrap()
            .data
        {
            EventData::Gtid(g) => {
                assert_eq!(g.gno, 42);
                assert_eq!(g.last_committed, Some(5));
                assert_eq!(g.sequence_number, Some(6));
                assert_eq!(g.immediate_commit_timestamp, Some(ts));
                assert_eq!(g.transaction_length, Some(300));
                assert_eq!(g.original_server_version, Some(80036));
                assert_eq!(
                    g.gtid().unwrap().to_string(),
                    "11111111-1111-1111-1111-111111111111:42"
                );
            }
            other => panic!("{:?}", other),
        }
    }

    #[test]
    fn rows_event_without_table_map_fails() {
        let mut d = EventDecoder::new();
        let mut b = vec![9, 0, 0, 0, 0, 0];
        b.put_u16(0);
        b.put_u16(2);
        b.put_lenenc_int(1);
        b.put_u8(1);
        assert!(matches!(
            d.decode(&build_event(EventType::WriteRows, 0, &b, false)),
            Err(CdcError::InvalidEvent(_))
        ));
    }
}
