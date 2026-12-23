//! MySQL CDC 실행 예제
//!
//! 변경 이벤트를 JSON 한 줄씩 표준 출력으로 내보내고, 커밋 오프셋을 파일에 저장한다.
//! 재실행하면 저장된 오프셋부터 이어서 읽는다.
//!
//! 환경 변수: DB_HOST, DB_PORT, DB_USER, DB_PASSWORD, DB_NAME (대상 DB, 쉼표 구분),
//!            CDC_SERVER_ID, CDC_SNAPSHOT (initial|initial_only|schema_only|never),
//!            CDC_OFFSET_FILE (기본 ./cdc.offset),
//!            DB_SSL_MODE (disabled|preferred|required|verify_ca|verify_identity),
//!            DB_SSL_CA, DB_SSL_CERT, DB_SSL_KEY (PEM 파일 경로)

use rust_mysql::protocol::SslOptions;
use rust_mysql::{BinlogOffset, CdcConfig, CdcEngine, CdcMessage, ConnectOptions, SnapshotMode};
use std::env;

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

/// DB_SSL_* 환경 변수로 TLS 옵션 구성
fn ssl_from_env() -> rust_mysql::Result<SslOptions> {
    let mut ssl = SslOptions::default();
    if let Ok(mode) = env::var("DB_SSL_MODE") {
        ssl.mode = mode.parse()?;
    }
    ssl.ca = env::var("DB_SSL_CA").ok().map(Into::into);
    ssl.cert = env::var("DB_SSL_CERT").ok().map(Into::into);
    ssl.key = env::var("DB_SSL_KEY").ok().map(Into::into);
    Ok(ssl)
}

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {}", e);
        std::process::exit(1);
    }
}

fn run() -> rust_mysql::Result<()> {
    let offset_file = env_or("CDC_OFFSET_FILE", "cdc.offset");
    let start_offset = BinlogOffset::load(&offset_file)?;

    let snapshot_mode = match env_or("CDC_SNAPSHOT", "initial").as_str() {
        "initial_only" => SnapshotMode::InitialOnly,
        "schema_only" => SnapshotMode::SchemaOnly,
        "never" => SnapshotMode::Never,
        _ => SnapshotMode::Initial,
    };

    let config = CdcConfig {
        connect: ConnectOptions {
            host: env_or("DB_HOST", "localhost"),
            port: env_or("DB_PORT", "3306").parse().unwrap_or(3306),
            user: env_or("DB_USER", "root"),
            password: env_or("DB_PASSWORD", "rootpassword"),
            ssl: ssl_from_env()?,
            ..Default::default()
        },
        server_id: env_or("CDC_SERVER_ID", "65535").parse().unwrap_or(65535),
        databases: env_or("DB_NAME", "testdb")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect(),
        snapshot_mode,
        start_offset: start_offset.clone(),
        ..Default::default()
    };

    if let Some(off) = &start_offset {
        eprintln!(
            "resuming from {} (gtid: {})",
            off.binlog_position, off.gtid_set
        );
    }

    let mut engine = CdcEngine::new(config);
    let res = engine.run(|msg| {
        match msg {
            CdcMessage::Change(event) => println!("{}", event.to_json()),
            // 트랜잭션 경계마다 오프셋 저장 → 재시작 시 정확히 이어서 읽음
            CdcMessage::Commit(offset) => offset.save(&offset_file)?,
        }
        Ok(())
    });
    for w in engine.warnings() {
        eprintln!("warning: {}", w);
    }
    res
}
