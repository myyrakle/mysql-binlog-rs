//! MySQL 복제 프로토콜 클라이언트
//!
//! 복제 replica 처럼 서버에 붙어 binlog 이벤트 스트림을 받는다.
//!
//! 1. 핸드셰이크 / 인증
//! 2. `SET @master_binlog_checksum = @@global.binlog_checksum` — 서버가 체크섬을 붙인 채로 보내도록
//! 3. `SET @master_heartbeat_period = N` — 조용할 때도 HEARTBEAT 이벤트를 받아 연결 상태를 확인
//! 4. `COM_REGISTER_SLAVE` — `SHOW REPLICAS` 에 표시
//! 5. `COM_BINLOG_DUMP` (파일/위치) 또는 `COM_BINLOG_DUMP_GTID` (GTID 집합)
//! 6. 이후 서버가 `0x00 + 이벤트` 패킷을 계속 보낸다. non-blocking 모드면 끝에서 EOF.
//!
//! 위치 추적: 각 이벤트의 `log_pos` 가 다음 위치이고, ROTATE 이벤트가 파일을 바꾼다.
//! 재시작 안전 지점은 트랜잭션 커밋 직후(`committed_offset`) 이다.

use crate::binlog::constants::ChecksumAlg;
use crate::binlog::event::{BinlogEvent, EventData, EventDecoder};
use crate::binlog::EventType;
use crate::buf::WriteExt;
use crate::crypto::random;
use crate::error::{CdcError, Result};
use crate::gtid::{Gtid, GtidSet};
use crate::offset::{BinlogOffset, BinlogPosition};
use crate::protocol::conn::quote_string;
use crate::protocol::{commands, is_eof, is_err, parse_err_packet, ConnectOptions, Connection};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

const BINLOG_DUMP_NON_BLOCK: u16 = 0x01;
const BINLOG_THROUGH_GTID: u16 = 0x04;

/// 스트리밍 시작 위치
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartPosition {
    /// 서버의 현재 위치 (`SHOW BINARY LOG STATUS`) — 이후 변경만 받음
    Current,
    /// 서버에 남아 있는 가장 오래된 binlog 의 처음부터
    Earliest,
    /// 지정한 파일/위치부터. 그 위치까지 실행된 GTID 는 알 수 없으므로
    /// 다음 binlog 파일의 PREVIOUS_GTIDS 를 만날 때까지 GTID 추적이 불완전하다.
    Position(BinlogPosition),
    /// 저장해 둔 오프셋(파일/위치 + 그 시점까지의 GTID 집합)부터
    Offset(BinlogOffset),
    /// 지정한 GTID 집합에 포함되지 않은 트랜잭션부터 (GTID 모드 필요)
    Gtid(GtidSet),
}

/// 재접속 정책
#[derive(Debug, Clone)]
pub struct ReconnectPolicy {
    /// 최대 연속 재시도 횟수 (None = 무제한)
    pub max_retries: Option<u32>,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for ReconnectPolicy {
    fn default() -> Self {
        ReconnectPolicy {
            max_retries: Some(10),
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(30),
        }
    }
}

/// 복제 클라이언트 설정
#[derive(Debug, Clone)]
pub struct BinlogClientConfig {
    pub connect: ConnectOptions,
    /// 이 클라이언트의 server_id. 같은 서버에 붙는 다른 replica 와 겹치면 안 된다.
    pub server_id: u32,
    pub start: StartPosition,
    /// true 면 새 이벤트를 계속 기다림, false 면 현재 끝에서 종료
    pub blocking: bool,
    /// 서버 heartbeat 주기. 이 주기의 2배+여유 동안 아무 패킷도 없으면 연결 끊김으로 판단.
    pub heartbeat_interval: Option<Duration>,
    pub verify_checksum: bool,
    /// COM_REGISTER_SLAVE 전송 여부
    pub register_replica: bool,
    /// 연결이 끊기면 마지막 커밋 지점부터 자동 재접속
    pub reconnect: Option<ReconnectPolicy>,
}

impl Default for BinlogClientConfig {
    fn default() -> Self {
        BinlogClientConfig {
            connect: ConnectOptions::default(),
            server_id: 65_535,
            start: StartPosition::Current,
            blocking: true,
            heartbeat_interval: Some(Duration::from_secs(30)),
            verify_checksum: true,
            register_replica: true,
            reconnect: Some(ReconnectPolicy::default()),
        }
    }
}

/// 다른 스레드에서 스트림을 중단시키는 핸들
#[derive(Clone)]
pub struct ShutdownHandle {
    stopped: Arc<AtomicBool>,
    socket: Arc<Mutex<Option<TcpStream>>>,
}

impl ShutdownHandle {
    pub fn shutdown(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Ok(guard) = self.socket.lock() {
            if let Some(s) = guard.as_ref() {
                let _ = s.shutdown(std::net::Shutdown::Both);
            }
        }
    }

    pub fn is_shutdown(&self) -> bool {
        self.stopped.load(Ordering::SeqCst)
    }
}

/// binlog 이벤트 스트림
pub struct BinlogStream {
    config: BinlogClientConfig,
    conn: Option<Connection>,
    decoder: EventDecoder,
    server_version: String,
    replica_uuid: String,

    /// 다음에 읽을 위치
    position: BinlogPosition,
    /// 처리한 GTID 집합 (현재 트랜잭션 제외)
    gtid_set: GtidSet,
    /// gtid_set 이 서버 실행 이력을 빠짐없이 담고 있는지 (GTID 로 재접속 가능 여부)
    gtid_complete: bool,
    /// 진행 중인 트랜잭션의 GTID
    current_gtid: Option<Gtid>,
    in_transaction: bool,
    /// 마지막 커밋 직후 오프셋 (재시작 안전 지점)
    committed: BinlogOffset,
    /// 재접속 후, 이미 전달한 이벤트를 다시 내보내지 않도록 이 위치까지 건너뜀
    skip_until: Option<BinlogPosition>,
    finished: bool,

    shutdown: ShutdownHandle,
}

impl BinlogStream {
    /// 서버에 접속하고 dump 를 시작
    pub fn connect(config: BinlogClientConfig) -> Result<Self> {
        let mut replica_uuid_bytes = [0u8; 16];
        random::fill(&mut replica_uuid_bytes);
        replica_uuid_bytes[6] = (replica_uuid_bytes[6] & 0x0f) | 0x40;
        replica_uuid_bytes[8] = (replica_uuid_bytes[8] & 0x3f) | 0x80;
        let replica_uuid = crate::gtid::Uuid(replica_uuid_bytes).to_string();

        let mut stream = BinlogStream {
            config,
            conn: None,
            decoder: EventDecoder::new(),
            server_version: String::new(),
            replica_uuid,
            position: BinlogPosition::new("", 4),
            gtid_set: GtidSet::new(),
            gtid_complete: false,
            current_gtid: None,
            in_transaction: false,
            committed: BinlogOffset::new(BinlogPosition::new("", 4), GtidSet::new()),
            skip_until: None,
            finished: false,
            shutdown: ShutdownHandle {
                stopped: Arc::new(AtomicBool::new(false)),
                socket: Arc::new(Mutex::new(None)),
            },
        };
        stream
            .decoder
            .set_verify_checksum(stream.config.verify_checksum);
        let start = stream.config.start.clone();
        stream.open(start)?;
        Ok(stream)
    }

    /// 다음에 읽을 위치
    pub fn position(&self) -> &BinlogPosition {
        &self.position
    }

    /// 지금까지 커밋 완료된 GTID 집합
    pub fn gtid_set(&self) -> &GtidSet {
        &self.gtid_set
    }

    /// 재시작 안전 지점 (마지막 커밋 직후)
    pub fn committed_offset(&self) -> &BinlogOffset {
        &self.committed
    }

    /// GTID 집합이 서버 실행 이력을 빠짐없이 반영하고 있는지
    pub fn is_gtid_set_complete(&self) -> bool {
        self.gtid_complete
    }

    pub fn current_gtid(&self) -> Option<Gtid> {
        self.current_gtid
    }

    pub fn server_version(&self) -> &str {
        &self.server_version
    }

    pub fn decoder(&self) -> &EventDecoder {
        &self.decoder
    }

    pub fn decoder_mut(&mut self) -> &mut EventDecoder {
        &mut self.decoder
    }

    pub fn shutdown_handle(&self) -> ShutdownHandle {
        self.shutdown.clone()
    }

    pub fn config(&self) -> &BinlogClientConfig {
        &self.config
    }

    /// 접속 + 세션 설정 + dump 요청
    fn open(&mut self, start: StartPosition) -> Result<()> {
        let mut conn = Connection::connect(&self.config.connect)?;
        self.server_version = conn.server_version().to_string();

        // 1. 체크섬 협상
        let checksum = match conn.query_first("SELECT @@global.binlog_checksum") {
            Ok(v) => ChecksumAlg::from_name(v.as_deref().unwrap_or("NONE")),
            // 5.6 미만: 변수 없음 → 체크섬 없음
            Err(CdcError::ServerError { .. }) => ChecksumAlg::Off,
            Err(e) => return Err(e),
        };
        if checksum == ChecksumAlg::Crc32 {
            conn.execute("SET @master_binlog_checksum = @@global.binlog_checksum")?;
            // 8.0.26+ 의 새 이름. 구버전에서는 의미 없는 사용자 변수일 뿐이다.
            conn.execute("SET @source_binlog_checksum = @@global.binlog_checksum")?;
        }
        self.decoder.set_checksum(checksum);

        // 2. heartbeat (나노초 단위)
        if let Some(hb) = self.config.heartbeat_interval {
            let ns = hb.as_nanos();
            conn.execute(&format!("SET @master_heartbeat_period = {}", ns))?;
            conn.execute(&format!("SET @source_heartbeat_period = {}", ns))?;
        }

        // 3. replica uuid: 같은 uuid 로 다시 붙으면 서버가 이전 dump 스레드를 정리한다
        let uuid = quote_string(&self.replica_uuid);
        conn.execute(&format!("SET @slave_uuid = {}", uuid))?;
        conn.execute(&format!("SET @replica_uuid = {}", uuid))?;
        if conn.is_mariadb() {
            // MariaDB: GTID 이벤트 등을 이해한다고 알림
            conn.execute("SET @mariadb_slave_capability = 4")?;
        }

        // 4. 시작 위치 확정
        let start = match start {
            StartPosition::Current => {
                let (pos, gtids) = current_position(&mut conn)?;
                StartPosition::Offset(BinlogOffset::new(pos, gtids))
            }
            StartPosition::Earliest => {
                let r = conn.query("SHOW BINARY LOGS")?;
                let file = r.first_value().ok_or_else(|| {
                    CdcError::QueryError("binary logging 이 비활성화되어 있습니다".to_string())
                })?;
                StartPosition::Position(BinlogPosition::new(file, 4))
            }
            other => other,
        };

        // 5. replica 등록
        if self.config.register_replica {
            register_replica(&mut conn, &self.config)?;
        }

        // 6. dump 요청
        let mut flags = 0u16;
        if !self.config.blocking {
            flags |= BINLOG_DUMP_NON_BLOCK;
        }
        match &start {
            StartPosition::Position(_) | StartPosition::Offset(_) => {
                let (pos, gtids) = match &start {
                    StartPosition::Offset(off) => (&off.binlog_position, Some(&off.gtid_set)),
                    StartPosition::Position(pos) => (pos, None),
                    _ => unreachable!(),
                };
                // 오프셋이 GTID 집합을 함께 가지고 있으면 추적이 완전하다
                // (GTID 모드가 아닌 서버라면 집합은 비어 있고, 재접속은 위치 기반)
                self.gtid_set = gtids.cloned().unwrap_or_default();
                self.gtid_complete = gtids.is_some();
                if pos.position > u32::MAX as u64 {
                    return Err(CdcError::Unsupported(
                        "4GB 를 넘는 binlog 위치는 GTID 로 시작해야 합니다".to_string(),
                    ));
                }
                let mut p = Vec::new();
                p.put_u32(pos.position as u32);
                p.put_u16(flags);
                p.put_u32(self.config.server_id);
                p.extend_from_slice(pos.filename.as_bytes());
                conn.send_command(commands::COM_BINLOG_DUMP, &p)?;
                self.position = pos.clone();
            }
            StartPosition::Gtid(set) => {
                let data = set.encode();
                let mut p = Vec::new();
                p.put_u16(flags | BINLOG_THROUGH_GTID);
                p.put_u32(self.config.server_id);
                p.put_u32(0); // binlog name 길이 (GTID 로 찾으므로 비움)
                p.put_u64(4);
                p.put_u32(data.len() as u32);
                p.extend_from_slice(&data);
                conn.send_command(commands::COM_BINLOG_DUMP_GTID, &p)?;
                self.gtid_set = set.clone();
                self.gtid_complete = true;
                self.position = BinlogPosition::new("", 4);
            }
            StartPosition::Current | StartPosition::Earliest => unreachable!(),
        }

        if self.committed.binlog_position.filename.is_empty() {
            self.committed = BinlogOffset::new(self.position.clone(), self.gtid_set.clone());
        }

        // 7. 스트림 read timeout: heartbeat 기반
        let timeout = self
            .config
            .heartbeat_interval
            .map(|hb| hb * 2 + Duration::from_secs(5));
        conn.set_read_timeout(timeout)?;

        if let Ok(mut guard) = self.shutdown.socket.lock() {
            *guard = conn.stream.try_clone_socket().ok();
        }
        self.conn = Some(conn);
        Ok(())
    }

    /// 다음 이벤트. non-blocking 모드에서 끝에 도달하면 `Ok(None)`.
    pub fn next_event(&mut self) -> Result<Option<BinlogEvent>> {
        let mut attempt = 0u32;
        loop {
            if self.finished {
                return Ok(None);
            }
            match self.read_one() {
                Ok(Some(ev)) => {
                    if self.should_skip(&ev) {
                        continue;
                    }
                    return Ok(Some(ev));
                }
                Ok(None) => {
                    self.finished = true;
                    return Ok(None);
                }
                Err(e) => {
                    if self.shutdown.is_shutdown() {
                        self.finished = true;
                        return Ok(None);
                    }
                    let policy = match (&self.config.reconnect, e.is_disconnect()) {
                        (Some(p), true) => p.clone(),
                        _ => return Err(e),
                    };
                    if policy.max_retries.is_some_and(|m| attempt >= m) {
                        return Err(e);
                    }
                    let backoff = policy
                        .initial_backoff
                        .saturating_mul(1 << attempt.min(16))
                        .min(policy.max_backoff);
                    attempt += 1;
                    thread::sleep(backoff);
                    if let Err(e) = self.reconnect() {
                        if !e.is_disconnect() && !matches!(e, CdcError::ConnectionError(_)) {
                            return Err(e);
                        }
                    }
                }
            }
        }
    }

    /// 마지막 커밋 지점부터 다시 dump. 그 사이에 이미 내보낸 이벤트는 건너뛴다.
    fn reconnect(&mut self) -> Result<()> {
        if let Some(c) = self.conn.take() {
            c.stream.shutdown();
        }
        let already_delivered = self.position.clone();
        // GTID 집합이 완전할 때만 GTID 로 재개 (불완전한 집합으로 재개하면 이력 전체를 다시 받음)
        let start = if self.gtid_complete && !self.committed.gtid_set.is_empty() {
            StartPosition::Gtid(self.committed.gtid_set.clone())
        } else if self.gtid_complete {
            StartPosition::Offset(self.committed.clone())
        } else {
            StartPosition::Position(self.committed.binlog_position.clone())
        };
        self.decoder = EventDecoder::new();
        self.decoder
            .set_verify_checksum(self.config.verify_checksum);
        self.current_gtid = None;
        self.in_transaction = false;
        self.gtid_set = self.committed.gtid_set.clone();
        self.open(start)?;
        if already_delivered > self.committed.binlog_position {
            self.skip_until = Some(already_delivered);
        }
        Ok(())
    }

    fn should_skip(&mut self, ev: &BinlogEvent) -> bool {
        let Some(until) = &self.skip_until else {
            return false;
        };
        // 파일 전환/설명 이벤트는 위치 정보이므로 그대로 통과
        if matches!(
            ev.header.event_type,
            EventType::Rotate
                | EventType::FormatDescription
                | EventType::Heartbeat
                | EventType::HeartbeatV2
        ) {
            return false;
        }
        if self.position <= *until {
            true
        } else {
            self.skip_until = None;
            false
        }
    }

    fn read_one(&mut self) -> Result<Option<BinlogEvent>> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| CdcError::ConnectionError("not connected".to_string()))?;
        let packet = conn.read_packet()?;
        if is_err(&packet) {
            return Err(parse_err_packet(&packet));
        }
        if is_eof(&packet) {
            return Ok(None);
        }
        if packet.first() != Some(&0x00) {
            return Err(CdcError::protocol(format!(
                "unexpected binlog packet header 0x{:02x}",
                packet.first().copied().unwrap_or(0)
            )));
        }
        let ev = self.decoder.decode(&packet[1..])?;
        self.track(&ev);
        Ok(Some(ev))
    }

    /// 위치 / GTID / 트랜잭션 경계 갱신
    fn track(&mut self, ev: &BinlogEvent) {
        let h = &ev.header;
        match &ev.data {
            EventData::Rotate(r) => {
                self.position = BinlogPosition::new(r.next_binlog.clone(), r.position);
                if !self.in_transaction {
                    self.committed.binlog_position = self.position.clone();
                }
                return;
            }
            EventData::Heartbeat { log_file, log_pos } => {
                if !log_file.is_empty() && self.position.filename.is_empty() {
                    self.position.filename = log_file.clone();
                }
                if let Some(p) = log_pos {
                    if !self.in_transaction {
                        self.position.position = *p;
                    }
                }
                return;
            }
            _ => {}
        }

        if h.log_pos != 0 && !h.is_artificial() {
            self.position.position = h.log_pos as u64;
        }

        let mut commit = false;
        match &ev.data {
            EventData::Gtid(g) => {
                // 트랜잭션 시작은 뒤따르는 BEGIN 으로 판단 (DDL 은 BEGIN 없이 단독 문장)
                self.current_gtid = g.gtid();
            }
            EventData::PreviousGtids(set) => {
                // 이 파일 이전까지 실행된 전체 GTID: 합치면 추적이 완전해진다
                self.gtid_set.union(set);
                self.gtid_complete = true;
                if !self.in_transaction {
                    self.committed.gtid_set = self.gtid_set.clone();
                }
            }
            EventData::Query(q) => {
                let upper = q.query.trim().to_ascii_uppercase();
                if upper == "BEGIN" || upper.starts_with("XA START") {
                    self.in_transaction = true;
                } else if !self.in_transaction || upper == "COMMIT" || upper == "ROLLBACK" {
                    // 트랜잭션 밖의 단독 문장(DDL 등) 또는 COMMIT/ROLLBACK 은 트랜잭션 종료.
                    // 트랜잭션 안의 문장(statement 기반 DML, SAVEPOINT 등)은 계속 진행.
                    commit = true;
                }
            }
            EventData::Xid { .. } | EventData::XaPrepare(_) => commit = true,
            _ => {}
        }

        if commit {
            if let Some(g) = self.current_gtid.take() {
                self.gtid_set.add(g);
            }
            self.in_transaction = false;
            self.committed = BinlogOffset::new(self.position.clone(), self.gtid_set.clone());
        }
    }

    /// 백그라운드 스레드에서 스트리밍하며 채널로 이벤트를 보낸다
    pub fn spawn(
        config: BinlogClientConfig,
    ) -> Result<(
        mpsc::Receiver<Result<BinlogEvent>>,
        ShutdownHandle,
        thread::JoinHandle<()>,
    )> {
        let mut stream = BinlogStream::connect(config)?;
        let handle = stream.shutdown_handle();
        let (tx, rx) = mpsc::sync_channel(1024);
        let join = thread::Builder::new()
            .name("binlog-stream".to_string())
            .spawn(move || loop {
                match stream.next_event() {
                    Ok(Some(ev)) => {
                        if tx.send(Ok(ev)).is_err() {
                            stream.shutdown_handle().shutdown();
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(e));
                        break;
                    }
                }
            })
            .map_err(|e| CdcError::Other(format!("failed to spawn thread: {}", e)))?;
        Ok((rx, handle, join))
    }
}

impl Iterator for BinlogStream {
    type Item = Result<BinlogEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_event().transpose()
    }
}

impl Drop for BinlogStream {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            c.stream.shutdown();
        }
    }
}

/// 현재 binlog 위치와 실행된 GTID 집합
pub fn current_position(conn: &mut Connection) -> Result<(BinlogPosition, GtidSet)> {
    // 8.2+ 는 SHOW BINARY LOG STATUS, 그 이전은 SHOW MASTER STATUS
    let r = match conn.query("SHOW BINARY LOG STATUS") {
        Ok(r) => r,
        Err(CdcError::ServerError { .. }) => conn.query("SHOW MASTER STATUS")?,
        Err(e) => return Err(e),
    };
    let file = r.get_str(0, 0).ok_or_else(|| {
        CdcError::QueryError(
            "binlog 상태를 알 수 없습니다 (log_bin 비활성화 또는 REPLICATION CLIENT 권한 없음)"
                .to_string(),
        )
    })?;
    let pos = r
        .get_str(0, 1)
        .and_then(|p| p.parse::<u64>().ok())
        .unwrap_or(4);
    let gtids = r
        .column_index("Executed_Gtid_Set")
        .and_then(|i| r.get_str(0, i))
        .map(|s| GtidSet::parse(&s))
        .transpose()?
        .unwrap_or_default();
    Ok((BinlogPosition::new(file, pos), gtids))
}

fn register_replica(conn: &mut Connection, config: &BinlogClientConfig) -> Result<()> {
    let host = "rust-binlog-client";
    let mut p = Vec::new();
    p.put_u32(config.server_id);
    p.put_u8(host.len() as u8);
    p.extend_from_slice(host.as_bytes());
    let user = config.connect.user.as_bytes();
    p.put_u8(user.len().min(255) as u8);
    p.extend_from_slice(&user[..user.len().min(255)]);
    p.put_u8(0); // password (보내지 않음)
    p.put_u16(0); // port
    p.put_u32(0); // replication rank
    p.put_u32(0); // master id
    conn.send_command(commands::COM_REGISTER_SLAVE, &p)?;
    conn.read_ok()?;
    Ok(())
}
