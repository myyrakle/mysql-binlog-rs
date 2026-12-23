//! 텍스트 프로토콜 MySQL 연결
//!
//! 복제 연결의 사전 설정(`SET @master_binlog_checksum ...`)과 CDC 엔진의 메타데이터 조회,
//! 스냅샷 쿼리에 사용한다.

use super::auth::{self, AuthParams, Handshake};
use super::packet::PacketStream;
use super::tls::SslOptions;
use super::{commands, is_eof, is_err, parse_err_packet, OkPacket, SERVER_MORE_RESULTS_EXISTS};
use crate::buf::Reader;
use crate::error::{CdcError, Result};
use std::time::Duration;

/// 연결 옵션
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub database: Option<String>,
    pub connect_timeout: Option<Duration>,
    /// 일반 쿼리용 read timeout. binlog 스트림에서는 heartbeat 주기에 맞춰 별도로 설정한다.
    pub read_timeout: Option<Duration>,
    /// 서버 RSA 공개키(PEM). 지정하지 않으면 필요할 때 서버에 요청한다.
    pub server_public_key: Option<String>,
    /// TLS 설정 (기본: Preferred — 서버가 지원하면 암호화)
    pub ssl: SslOptions,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        ConnectOptions {
            host: "localhost".to_string(),
            port: 3306,
            user: "root".to_string(),
            password: String::new(),
            database: None,
            connect_timeout: Some(Duration::from_secs(10)),
            read_timeout: Some(Duration::from_secs(60)),
            server_public_key: None,
            ssl: SslOptions::default(),
        }
    }
}

/// 컬럼 정의 (필요한 필드만)
#[derive(Debug, Clone)]
pub struct Column {
    pub schema: String,
    pub table: String,
    pub name: String,
    pub collation: u16,
    pub column_type: u8,
    pub flags: u16,
    pub decimals: u8,
}

/// 텍스트 프로토콜 결과 행: 각 값은 NULL 이거나 바이트열
pub type Row = Vec<Option<Vec<u8>>>;

/// 쿼리 결과
#[derive(Debug, Clone, Default)]
pub struct QueryResult {
    pub columns: Vec<Column>,
    pub rows: Vec<Row>,
    pub ok: Option<OkPacket>,
}

impl QueryResult {
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    }

    /// (row, column) 값을 문자열로
    pub fn get_str(&self, row: usize, col: usize) -> Option<String> {
        self.rows
            .get(row)?
            .get(col)?
            .as_ref()
            .map(|v| String::from_utf8_lossy(v).into_owned())
    }

    /// 첫 행 첫 컬럼
    pub fn first_value(&self) -> Option<String> {
        self.get_str(0, 0)
    }
}

pub struct Connection {
    pub(crate) stream: PacketStream,
    handshake: Handshake,
    capabilities: u32,
    options: ConnectOptions,
}

impl Connection {
    pub fn connect(options: &ConnectOptions) -> Result<Self> {
        let mut stream =
            PacketStream::connect(&options.host, options.port, options.connect_timeout)?;
        stream.set_read_timeout(options.connect_timeout.or(options.read_timeout))?;

        let greeting = stream.read_packet()?;
        let handshake = Handshake::parse(&greeting)?;

        let capabilities = auth::authenticate(
            &mut stream,
            &handshake,
            &AuthParams {
                host: &options.host,
                user: &options.user,
                password: &options.password,
                database: options.database.as_deref(),
                server_public_key: options.server_public_key.as_deref(),
                ssl: &options.ssl,
            },
        )?;

        stream.set_read_timeout(options.read_timeout)?;

        Ok(Connection {
            stream,
            handshake,
            capabilities,
            options: options.clone(),
        })
    }

    pub fn options(&self) -> &ConnectOptions {
        &self.options
    }

    pub fn server_version(&self) -> &str {
        &self.handshake.server_version
    }

    /// (major, minor, patch)
    pub fn server_version_tuple(&self) -> (u32, u32, u32) {
        parse_version(&self.handshake.server_version)
    }

    /// MariaDB 서버 여부
    pub fn is_mariadb(&self) -> bool {
        self.handshake
            .server_version
            .to_lowercase()
            .contains("mariadb")
    }

    /// TLS 로 암호화된 연결인지
    pub fn is_tls(&self) -> bool {
        self.stream.is_tls()
    }

    /// 협상된 TLS 버전/cipher suite
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<String> {
        self.stream.tls_info()
    }

    pub fn connection_id(&self) -> u32 {
        self.handshake.connection_id
    }

    pub fn capabilities(&self) -> u32 {
        self.capabilities
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<()> {
        self.stream.set_read_timeout(timeout)
    }

    /// 커맨드 전송 (sequence id 초기화)
    pub(crate) fn send_command(&mut self, command: u8, payload: &[u8]) -> Result<()> {
        self.stream.reset_seq();
        let mut p = Vec::with_capacity(payload.len() + 1);
        p.push(command);
        p.extend_from_slice(payload);
        self.stream.write_packet(&p)
    }

    pub(crate) fn read_packet(&mut self) -> Result<Vec<u8>> {
        self.stream.read_packet()
    }

    /// OK 또는 ERR 패킷 하나를 기대하고 읽음
    pub(crate) fn read_ok(&mut self) -> Result<OkPacket> {
        let p = self.read_packet()?;
        if is_err(&p) {
            return Err(parse_err_packet(&p));
        }
        OkPacket::parse(&p)
    }

    /// 텍스트 쿼리 실행. 결과셋이 여러 개면 첫 번째 것을 반환하고 나머지는 소비한다.
    pub fn query(&mut self, sql: &str) -> Result<QueryResult> {
        let mut rows = Vec::new();
        let (columns, ok) = self.query_each(sql, |_, row| {
            rows.push(row);
            Ok(())
        })?;
        Ok(QueryResult { columns, rows, ok })
    }

    /// 행을 메모리에 모으지 않고 하나씩 콜백으로 전달 (대용량 스냅샷용).
    /// 첫 번째 결과셋의 행만 전달하며, 반환값은 (컬럼 정의, OK 패킷).
    pub fn query_each<F>(
        &mut self,
        sql: &str,
        mut on_row: F,
    ) -> Result<(Vec<Column>, Option<OkPacket>)>
    where
        F: FnMut(&[Column], Row) -> Result<()>,
    {
        self.send_command(commands::COM_QUERY, sql.as_bytes())?;
        let mut first: Option<(Vec<Column>, Option<OkPacket>)> = None;
        let mut callback_err = None;
        loop {
            let is_first = first.is_none();
            let (columns, ok, more) = self.read_result(&mut |cols, row| {
                if is_first && callback_err.is_none() {
                    // 콜백이 실패해도 프로토콜 동기화를 위해 결과셋은 끝까지 읽는다
                    if let Err(e) = on_row(cols, row) {
                        callback_err = Some(e);
                    }
                }
                Ok(())
            })?;
            if is_first {
                first = Some((columns, ok));
            }
            if !more {
                break;
            }
        }
        if let Some(e) = callback_err {
            return Err(e);
        }
        Ok(first.unwrap_or_default())
    }

    /// 결과셋 없이 실행 (INSERT/UPDATE/SET ...)
    pub fn execute(&mut self, sql: &str) -> Result<OkPacket> {
        let r = self.query(sql)?;
        Ok(r.ok.unwrap_or_default())
    }

    pub fn query_first(&mut self, sql: &str) -> Result<Option<String>> {
        Ok(self.query(sql)?.first_value())
    }

    pub fn ping(&mut self) -> Result<()> {
        self.send_command(commands::COM_PING, &[])?;
        self.read_ok().map(|_| ())
    }

    /// COM_QUIT 후 소켓 종료
    pub fn close(mut self) {
        let _ = self.send_command(commands::COM_QUIT, &[]);
        self.stream.shutdown();
    }

    /// 결과 하나 읽기: (컬럼, OK 패킷, 다음 결과 존재 여부)
    fn read_result(
        &mut self,
        on_row: &mut dyn FnMut(&[Column], Row) -> Result<()>,
    ) -> Result<(Vec<Column>, Option<OkPacket>, bool)> {
        let first = self.read_packet()?;
        match first.first() {
            Some(0x00) => {
                let ok = OkPacket::parse(&first)?;
                let more = ok.status_flags & SERVER_MORE_RESULTS_EXISTS != 0;
                return Ok((Vec::new(), Some(ok), more));
            }
            Some(0xff) => return Err(parse_err_packet(&first)),
            Some(0xfb) => {
                return Err(CdcError::Unsupported(
                    "LOAD DATA LOCAL INFILE 은 지원하지 않습니다".to_string(),
                ))
            }
            None => return Err(CdcError::protocol("empty response packet")),
            _ => {}
        }

        let column_count = Reader::new(&first).lenenc_int()? as usize;
        let mut columns = Vec::with_capacity(column_count);
        for _ in 0..column_count {
            let p = self.read_packet()?;
            columns.push(parse_column_definition(&p)?);
        }
        // 컬럼 정의 뒤 EOF
        let eof = self.read_packet()?;
        if !is_eof(&eof) {
            return Err(CdcError::protocol("expected EOF after column definitions"));
        }

        loop {
            let p = self.read_packet()?;
            if is_err(&p) {
                return Err(parse_err_packet(&p));
            }
            if is_eof(&p) {
                let mut r = Reader::new(&p);
                r.u8()?;
                let _warnings = r.u16().unwrap_or(0);
                let status = r.u16().unwrap_or(0);
                return Ok((columns, None, status & SERVER_MORE_RESULTS_EXISTS != 0));
            }
            let mut r = Reader::new(&p);
            let mut row = Vec::with_capacity(column_count);
            for _ in 0..column_count {
                row.push(r.lenenc_bytes_opt()?.map(|b| b.to_vec()));
            }
            on_row(&columns, row)?;
        }
    }
}

fn parse_column_definition(data: &[u8]) -> Result<Column> {
    let mut r = Reader::new(data);
    let _catalog = r.lenenc_bytes()?;
    let schema = r.lenenc_string()?;
    let table = r.lenenc_string()?;
    let _org_table = r.lenenc_bytes()?;
    let name = r.lenenc_string()?;
    let _org_name = r.lenenc_bytes()?;
    let _fixed_len = r.lenenc_int()?;
    let collation = r.u16()?;
    let _length = r.u32()?;
    let column_type = r.u8()?;
    let flags = r.u16()?;
    let decimals = r.u8()?;
    Ok(Column {
        schema,
        table,
        name,
        collation,
        column_type,
        flags,
        decimals,
    })
}

/// "8.0.36-log" → (8, 0, 36)
pub fn parse_version(v: &str) -> (u32, u32, u32) {
    let mut parts = v
        .split(|c: char| !c.is_ascii_digit())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u32>().unwrap_or(0));
    (
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
        parts.next().unwrap_or(0),
    )
}

/// SQL 문자열 리터럴 이스케이프 (작은따옴표 포함하여 반환)
pub fn quote_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for c in s.chars() {
        match c {
            '\'' => out.push_str("\\'"),
            '\\' => out.push_str("\\\\"),
            '\0' => out.push_str("\\0"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\x1a' => out.push_str("\\Z"),
            c => out.push(c),
        }
    }
    out.push('\'');
    out
}

/// 식별자 이스케이프 (백틱 포함하여 반환)
pub fn quote_ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "``"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_parsing() {
        assert_eq!(parse_version("8.0.36-log"), (8, 0, 36));
        assert_eq!(parse_version("5.7.44"), (5, 7, 44));
        assert_eq!(parse_version("10.11.6-MariaDB"), (10, 11, 6));
    }

    #[test]
    fn quoting() {
        assert_eq!(quote_string("it's"), "'it\\'s'");
        assert_eq!(quote_ident("a`b"), "`a``b`");
    }
}
