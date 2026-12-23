//! binlog 이벤트 덤프 (mysqlbinlog 와 비슷한 용도)
//!
//! 로컬 파일:   cargo run --example binlog_dump -- file /path/to/mysql-bin.000001
//! 서버 스트림: DB_HOST=localhost DB_PORT=3306 DB_USER=root DB_PASSWORD=rootpassword \
//!              cargo run --example binlog_dump -- stream [current|earliest|<file>:<pos>|gtid:<set>] [--follow]

use rust_mysql::binlog::event::{BinlogEvent, EventData};
use rust_mysql::client::{BinlogClientConfig, BinlogStream, StartPosition};
use rust_mysql::{BinlogFileReader, ConnectOptions, GtidSet};
use std::env;

fn main() {
    if let Err(e) = run() {
        eprintln!("error: {}", e);
        std::process::exit(1);
    }
}

fn run() -> rust_mysql::Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("file") => {
            let path = args.get(1).expect("binlog file path");
            let mut reader = BinlogFileReader::open(path)?;
            loop {
                let pos = reader.position();
                match reader.next_event()? {
                    Some(ev) => print_event(pos, &ev),
                    None => break,
                }
            }
        }
        Some("stream") => {
            let env_or = |k: &str, d: &str| env::var(k).unwrap_or_else(|_| d.to_string());
            let start = match args.get(1).map(String::as_str) {
                None | Some("current") => StartPosition::Current,
                Some("earliest") => StartPosition::Earliest,
                Some(s) if s.starts_with("gtid:") => StartPosition::Gtid(GtidSet::parse(&s[5..])?),
                Some(s) => StartPosition::Position(s.parse()?),
            };
            let stream = BinlogStream::connect(BinlogClientConfig {
                connect: ConnectOptions {
                    host: env_or("DB_HOST", "localhost"),
                    port: env_or("DB_PORT", "3306").parse().unwrap_or(3306),
                    user: env_or("DB_USER", "root"),
                    password: env_or("DB_PASSWORD", ""),
                    ssl: match env::var("DB_SSL_MODE") {
                        Ok(m) => rust_mysql::protocol::SslOptions {
                            mode: m.parse()?,
                            ca: env::var("DB_SSL_CA").ok().map(Into::into),
                            ..Default::default()
                        },
                        Err(_) => Default::default(),
                    },
                    ..Default::default()
                },
                server_id: env_or("SERVER_ID", "65534").parse().unwrap_or(65534),
                start,
                blocking: args.iter().any(|a| a == "--follow"),
                ..Default::default()
            })?;
            for ev in stream {
                let ev = ev?;
                print_event(0, &ev);
            }
        }
        _ => {
            eprintln!("usage: binlog_dump file <path> | stream [current|earliest|<file>:<pos>|gtid:<set>] [--follow]");
        }
    }
    Ok(())
}

fn print_event(pos: u64, ev: &BinlogEvent) {
    let h = &ev.header;
    let at = if pos > 0 {
        format!("#{:<8} ", pos)
    } else {
        String::new()
    };
    print!(
        "{}{:?} server_id={} size={} next={} ",
        at, h.event_type, h.server_id, h.event_size, h.log_pos
    );
    match &ev.data {
        EventData::FormatDescription(f) => {
            println!("server={} binlog_v{}", f.server_version, f.binlog_version)
        }
        EventData::Rotate(r) => println!("-> {}:{}", r.next_binlog, r.position),
        EventData::Query(q) => println!("db={} `{}`", q.database, q.query),
        EventData::Xid { xid } => println!("xid={}", xid),
        EventData::Gtid(g) => match g.gtid() {
            Some(gtid) => println!("{}", gtid),
            None => println!("anonymous"),
        },
        EventData::PreviousGtids(s) => println!("[{}]", s),
        EventData::TableMap(t) => {
            let cols: Vec<String> = t
                .columns
                .iter()
                .map(|c| {
                    format!(
                        "{}:{}{}",
                        c.name.clone().unwrap_or_else(|| format!("@{}", c.index)),
                        c.type_name(),
                        if c.unsigned { " UNSIGNED" } else { "" }
                    )
                })
                .collect();
            println!(
                "table_id={} {} ({})",
                t.table_id,
                t.full_name(),
                cols.join(", ")
            );
        }
        EventData::Rows(r) => {
            println!("{:?} {} rows={}", r.kind, r.table.full_name(), r.rows.len());
            let fmt = |img: &Option<rust_mysql::binlog::RowImage>| {
                img.as_ref().map(|cols| {
                    cols.iter()
                        .enumerate()
                        .filter_map(|(i, v)| {
                            v.as_ref().map(|v| format!("{}={}", r.column_name(i), v))
                        })
                        .collect::<Vec<_>>()
                        .join(", ")
                })
            };
            for ch in &r.rows {
                if let Some(b) = fmt(&ch.before) {
                    println!("    before: {}", b);
                }
                if let Some(a) = fmt(&ch.after) {
                    println!("    after:  {}", a);
                }
            }
        }
        EventData::RowsQuery { query } => println!("`{}`", query),
        EventData::Heartbeat { log_file, log_pos } => println!("{} {:?}", log_file, log_pos),
        EventData::TransactionPayload(p) => println!(
            "{:?} {} -> {} bytes, {} inner events",
            p.compression,
            p.payload_size,
            p.uncompressed_size,
            p.events.as_ref().map(|e| e.len()).unwrap_or(0)
        ),
        other => println!("{:?}", other),
    }
}
