//! 실제 MySQL 서버를 상대로 한 통합 테스트
//!
//! 실행:
//!   MYSQL_TEST_PORTS=33080,33084 cargo test --test mysql_integration -- --test-threads=1
//! (MYSQL_TEST_HOST 기본 127.0.0.1, MYSQL_TEST_USER 기본 root, MYSQL_TEST_PASSWORD 기본 rootpassword)
//! 환경 변수가 없으면 테스트는 아무것도 하지 않고 통과한다.

use rust_mysql::binlog::rows::RowsKind;
use rust_mysql::cdc::{CdcConfig, CdcEngine, OperationType, SnapshotMode};
use rust_mysql::client::{BinlogClientConfig, BinlogStream, StartPosition};
use rust_mysql::protocol::{ConnectOptions, Connection};
use rust_mysql::{BinlogEvent, CellValue, EventData};
use std::time::Duration;

fn servers() -> Vec<ConnectOptions> {
    let Ok(ports) = std::env::var("MYSQL_TEST_PORTS") else {
        eprintln!("MYSQL_TEST_PORTS 미설정: 통합 테스트 생략");
        return Vec::new();
    };
    let host = std::env::var("MYSQL_TEST_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let user = std::env::var("MYSQL_TEST_USER").unwrap_or_else(|_| "root".into());
    let password = std::env::var("MYSQL_TEST_PASSWORD").unwrap_or_else(|_| "rootpassword".into());
    ports
        .split(',')
        .map(|p| ConnectOptions {
            host: host.clone(),
            port: p.trim().parse().expect("port"),
            user: user.clone(),
            password: password.clone(),
            ..Default::default()
        })
        .collect()
}

fn connect(opts: &ConnectOptions) -> Connection {
    Connection::connect(opts).unwrap_or_else(|e| panic!("connect {}: {}", opts.port, e))
}

/// 현재 위치부터 non-blocking 으로 끝까지 이벤트 수집
fn collect_from(opts: &ConnectOptions, start: StartPosition, server_id: u32) -> Vec<BinlogEvent> {
    let stream = BinlogStream::connect(BinlogClientConfig {
        connect: opts.clone(),
        server_id,
        start,
        blocking: false,
        ..Default::default()
    })
    .expect("binlog stream");
    stream.map(|e| e.expect("event")).collect()
}

fn rows_events(events: &[BinlogEvent], table: &str) -> Vec<rust_mysql::binlog::RowsEvent> {
    events
        .iter()
        .filter_map(|e| match &e.data {
            EventData::Rows(r) if r.table.table == table => Some(r.clone()),
            _ => None,
        })
        .collect()
}

const ALL_TYPES_DDL: &str = "CREATE TABLE it_types (
    id INT UNSIGNED NOT NULL PRIMARY KEY,
    ti TINYINT, uti TINYINT UNSIGNED, si SMALLINT, mi MEDIUMINT, umi MEDIUMINT UNSIGNED,
    bi BIGINT, ubi BIGINT UNSIGNED,
    f FLOAT, d DOUBLE, dec1 DECIMAL(10,2), dec2 DECIMAL(30,10),
    dt DATE, tm TIME(3), dtm DATETIME(6), ts TIMESTAMP(2) NULL, yr YEAR,
    ch CHAR(5), vc VARCHAR(300), bin VARBINARY(10), tx TEXT, bl BLOB,
    en ENUM('small','medium','large'), st SET('a','b','c'),
    bt BIT(12), js JSON, g GEOMETRY NULL
) DEFAULT CHARSET=utf8mb4";

const ALL_TYPES_INSERT: &str = "INSERT INTO it_types VALUES (
    4294967295, -128, 255, -32768, -8388608, 16777215,
    -9223372036854775808, 18446744073709551615,
    1.5, -2.25, -12345678.90, 12345678901234567890.0123456789,
    '2024-02-29', '-838:59:58.123', '2024-11-13 10:30:00.123456', '2023-11-14 22:13:20.55', 2024,
    'ab', '한글 텍스트 ✓', 0x00FF10, 'long text', 0xDEADBEEF,
    'medium', 'a,c',
    b'101010101010', '{\"k\": [1, 2.5, \"s\", null, true], \"n\": {\"x\": -7}}', ST_GeomFromText('POINT(1 2)')
)";

fn check_all_types(get: &dyn Fn(&str) -> CellValue) {
    assert_eq!(get("id"), CellValue::UInt(4294967295));
    assert_eq!(get("ti"), CellValue::Int(-128));
    assert_eq!(get("uti"), CellValue::UInt(255));
    assert_eq!(get("si"), CellValue::Int(-32768));
    assert_eq!(get("mi"), CellValue::Int(-8388608));
    assert_eq!(get("umi"), CellValue::UInt(16777215));
    assert_eq!(get("bi"), CellValue::Int(i64::MIN));
    assert_eq!(get("ubi"), CellValue::UInt(u64::MAX));
    assert_eq!(get("f"), CellValue::Float(1.5));
    assert_eq!(get("d"), CellValue::Double(-2.25));
    assert_eq!(get("dec1").to_string(), "-12345678.90");
    assert_eq!(get("dec2").to_string(), "12345678901234567890.0123456789");
    assert_eq!(get("dt").to_string(), "2024-02-29");
    assert_eq!(get("tm").to_string(), "-838:59:58.123");
    assert_eq!(get("dtm").to_string(), "2024-11-13 10:30:00.123456");
    assert_eq!(get("ts").to_string(), "2023-11-14 22:13:20.55");
    assert_eq!(get("yr"), CellValue::Year(2024));
    assert_eq!(get("ch"), CellValue::String("ab".into()));
    assert_eq!(get("vc"), CellValue::String("한글 텍스트 ✓".into()));
    assert_eq!(get("bin"), CellValue::Bytes(vec![0x00, 0xff, 0x10]));
    assert_eq!(get("tx"), CellValue::String("long text".into()));
    assert_eq!(get("bl"), CellValue::Bytes(vec![0xde, 0xad, 0xbe, 0xef]));
    assert_eq!(get("en").to_string(), "medium");
    assert_eq!(get("st").to_string(), "a,c");
    assert_eq!(
        get("bt"),
        CellValue::Bit {
            value: 0b101010101010,
            bits: 12
        }
    );
    assert_eq!(
        get("js").to_string(),
        r#"{"k":[1,2.5,"s",null,true],"n":{"x":-7}}"#
    );
    match get("g") {
        // SRID(4) + WKB point: byte order(1) type(4) x(8) y(8)
        CellValue::Geometry(b) => assert_eq!(b.len(), 25),
        other => panic!("geometry: {:?}", other),
    }
}

#[test]
fn auth_and_text_queries() {
    for opts in servers() {
        // caching_sha2_password 서버에서는 첫 접속이 RSA full auth, 이후는 fast auth
        for _ in 0..2 {
            let mut c = connect(&opts);
            assert_eq!(c.query_first("SELECT 1 + 1").unwrap().as_deref(), Some("2"));
            let r = c.query("SELECT NULL AS n, 'x' AS s").unwrap();
            assert_eq!(r.rows[0][0], None);
            assert_eq!(r.column_index("s"), Some(1));
            c.close();
        }
        // 잘못된 비밀번호
        let mut bad = opts.clone();
        bad.password = "wrong".into();
        assert!(Connection::connect(&bad).is_err());
    }
}

#[test]
fn caching_sha2_full_auth_with_new_user() {
    for opts in servers() {
        let mut admin = connect(&opts);
        let user = format!("sha2_{}", opts.port);
        admin
            .execute(&format!("DROP USER IF EXISTS '{}'@'%'", user))
            .unwrap();
        admin
            .execute(&format!(
                "CREATE USER '{}'@'%' IDENTIFIED WITH caching_sha2_password BY 'S3cret!pw'",
                user
            ))
            .unwrap();
        // 캐시가 비어 있으므로 RSA 공개키 기반 full auth 경로를 탄다
        let mut o = opts.clone();
        o.user = user.clone();
        o.password = "S3cret!pw".into();
        for _ in 0..2 {
            let mut c = connect(&o);
            assert_eq!(
                c.query_first("SELECT CURRENT_USER()").unwrap().unwrap(),
                format!("{}@%", user)
            );
            c.close();
        }
        admin.execute(&format!("DROP USER '{}'@'%'", user)).unwrap();
    }
}

#[test]
fn decodes_all_column_types_from_binlog() {
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_db").unwrap();
        c.execute("USE it_db").unwrap();
        c.execute("DROP TABLE IF EXISTS it_types").unwrap();
        c.execute(ALL_TYPES_DDL).unwrap();
        c.execute("SET time_zone = '+00:00'").unwrap();

        let (start, _) = rust_mysql::cdc::server_position(&opts).unwrap();
        c.execute(ALL_TYPES_INSERT).unwrap();
        c.execute("UPDATE it_types SET vc = 'updated', js = JSON_SET(js, '$.n.x', 8) WHERE id = 4294967295")
            .unwrap();
        c.execute("DELETE FROM it_types").unwrap();

        // CDC 엔진 경로 (MINIMAL metadata 서버에서는 information_schema 로 이름 보강)
        let mut engine = CdcEngine::new(CdcConfig {
            connect: opts.clone(),
            server_id: 9100 + opts.port as u32 % 100,
            databases: vec!["it_db".into()],
            tables: Some(vec!["it_types".into()]),
            start_offset: Some(rust_mysql::BinlogOffset::new(
                start.clone(),
                Default::default(),
            )),
            blocking: false,
            ..Default::default()
        });
        let mut changes = Vec::new();
        let mut commits = 0;
        engine
            .run(|m| {
                match m {
                    rust_mysql::CdcMessage::Change(ev) => changes.push(ev),
                    rust_mysql::CdcMessage::Commit(_) => commits += 1,
                }
                Ok(())
            })
            .unwrap();
        assert!(commits >= 3, "트랜잭션마다 Commit 메시지");
        let dml: Vec<_> = changes
            .iter()
            .filter(|e| e.op != OperationType::Ddl)
            .collect();
        assert_eq!(dml.len(), 3, "port {}: {:#?}", opts.port, changes);

        let insert = dml[0];
        assert_eq!(insert.op, OperationType::Insert);
        assert_eq!(insert.primary_key, vec!["id".to_string()]);
        check_all_types(&|name| {
            insert
                .get_after(name)
                .cloned()
                .unwrap_or_else(|| panic!("no column {}", name))
        });

        let update = dml[1];
        assert_eq!(update.op, OperationType::Update);
        assert_eq!(
            update.get_before("vc"),
            Some(&CellValue::String("한글 텍스트 ✓".into()))
        );
        assert_eq!(
            update.get_after("vc"),
            Some(&CellValue::String("updated".into()))
        );
        assert_eq!(
            update.get_after("js").unwrap().to_string(),
            r#"{"k":[1,2.5,"s",null,true],"n":{"x":8}}"#
        );

        let delete = dml[2];
        assert_eq!(delete.op, OperationType::Delete);
        assert!(delete.after.is_none());
        // DELETE 의 before 는 UPDATE 이후 값
        assert_eq!(delete.get_before("id"), Some(&CellValue::UInt(4294967295)));
        assert_eq!(
            delete.get_before("vc"),
            Some(&CellValue::String("updated".into()))
        );
        assert_eq!(
            delete.get_before("dec2").unwrap().to_string(),
            "12345678901234567890.0123456789"
        );

        // JSON 직렬화가 가능한지
        let json = insert.to_json().to_json_string();
        assert!(json.contains(r#""op":"INSERT""#), "{}", json);
        c.close();
    }
}

#[test]
fn snapshot_then_stream() {
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_snap").unwrap();
        c.execute("USE it_snap").unwrap();
        c.execute("DROP TABLE IF EXISTS it_types").unwrap();
        c.execute(ALL_TYPES_DDL).unwrap();
        c.execute("SET time_zone = '+00:00'").unwrap();
        c.execute(ALL_TYPES_INSERT).unwrap();

        let mut engine = CdcEngine::new(CdcConfig {
            connect: opts.clone(),
            server_id: 9200 + opts.port as u32 % 100,
            databases: vec!["it_snap".into()],
            snapshot_mode: SnapshotMode::Initial,
            blocking: false,
            ..Default::default()
        });
        engine.start().unwrap();
        let mut snap = Vec::new();
        engine
            .snapshot(|ev| {
                snap.push(ev);
                Ok(())
            })
            .unwrap();
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].op, OperationType::Read);
        // 스냅샷 값도 binlog 값과 같은 표현이어야 한다
        check_all_types(&|name| snap[0].get_after(name).cloned().unwrap());

        // 스냅샷 이후 변경만 스트리밍으로 받아야 한다
        c.execute("UPDATE it_types SET ti = 1").unwrap();
        let mut streamed = Vec::new();
        while let Some(ev) = engine.next_change().unwrap() {
            streamed.push(ev);
        }
        assert_eq!(streamed.len(), 1, "{:#?}", streamed);
        assert_eq!(streamed[0].op, OperationType::Update);
        assert_eq!(streamed[0].get_after("ti"), Some(&CellValue::Int(1)));
        c.close();
    }
}

#[test]
fn large_rows_span_multiple_packets() {
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_big").unwrap();
        c.execute("USE it_big").unwrap();
        c.execute("DROP TABLE IF EXISTS big").unwrap();
        c.execute("CREATE TABLE big (id INT PRIMARY KEY, b LONGBLOB)")
            .unwrap();
        let (start, _) = rust_mysql::cdc::server_position(&opts).unwrap();

        // 20MB > 16MB 패킷 한계: 쿼리 전송과 binlog 이벤트 수신 모두 분할 패킷
        let size = 20 * 1024 * 1024;
        let mut sql = String::with_capacity(size * 2 + 64);
        sql.push_str("INSERT INTO big VALUES (1, 0x");
        for i in 0..size {
            sql.push_str(&format!("{:02X}", (i % 251) as u8));
        }
        sql.push(')');
        c.execute(&sql).unwrap();

        let events = collect_from(
            &opts,
            StartPosition::Position(start),
            9300 + opts.port as u32 % 100,
        );
        let rows = rows_events(&events, "big");
        assert_eq!(rows.len(), 1);
        match &rows[0].rows[0].after.as_ref().unwrap()[1] {
            Some(CellValue::Bytes(b)) => {
                assert_eq!(b.len(), size);
                assert!(b.iter().enumerate().all(|(i, v)| *v == (i % 251) as u8));
            }
            other => panic!("{:?}", other.as_ref().map(|v| v.to_string().len())),
        }
        c.execute("DROP TABLE big").unwrap();
        c.close();
    }
}

#[test]
fn partial_json_updates() {
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_pj").unwrap();
        c.execute("USE it_pj").unwrap();
        c.execute("DROP TABLE IF EXISTS pj").unwrap();
        c.execute("CREATE TABLE pj (id INT PRIMARY KEY, j JSON, k JSON)")
            .unwrap();
        c.execute(r#"INSERT INTO pj VALUES (1, '{"a": 1, "b": "long string value here"}', '[1]')"#)
            .unwrap();
        let (start, _) = rust_mysql::cdc::server_position(&opts).unwrap();
        c.execute("SET SESSION binlog_row_image = MINIMAL").unwrap();
        c.execute("SET SESSION binlog_row_value_options = PARTIAL_JSON")
            .unwrap();
        c.execute(
            "UPDATE pj SET j = JSON_SET(j, '$.a', 2), j = JSON_REMOVE(j, '$.b') WHERE id = 1",
        )
        .unwrap();

        let events = collect_from(
            &opts,
            StartPosition::Position(start),
            9400 + opts.port as u32 % 100,
        );
        let rows = rows_events(&events, "pj");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, RowsKind::PartialUpdate);
        let after = rows[0].rows[0].after.as_ref().unwrap();
        // MINIMAL: 변경된 j 만 after 이미지에 있음
        assert!(after[0].is_none() && after[2].is_none());
        match &after[1] {
            Some(CellValue::JsonDiff(d)) => {
                let s = CellValue::JsonDiff(d.clone()).to_string();
                assert_eq!(
                    s,
                    r#"[{"op":"REPLACE","path":"$.a","value":2},{"op":"REMOVE","path":"$.b"}]"#
                );
            }
            other => panic!("{:?}", other),
        }
        c.close();
    }
}

#[test]
fn gtid_resume_and_position_tracking() {
    for opts in servers() {
        let mut c = connect(&opts);
        let gtid_on = c
            .query_first("SELECT @@global.gtid_mode")
            .unwrap()
            .as_deref()
            == Some("ON");
        c.execute("CREATE DATABASE IF NOT EXISTS it_gtid").unwrap();
        c.execute("USE it_gtid").unwrap();
        c.execute("DROP TABLE IF EXISTS g").unwrap();
        c.execute("CREATE TABLE g (id INT PRIMARY KEY)").unwrap();

        let (start, gtids) = rust_mysql::cdc::server_position(&opts).unwrap();
        c.execute("INSERT INTO g VALUES (1)").unwrap();
        c.execute("INSERT INTO g VALUES (2)").unwrap();

        // 위치 기반: 끝까지 읽은 뒤 committed offset 이 서버 현재 위치/GTID 와 같아야 함
        let mut stream = BinlogStream::connect(BinlogClientConfig {
            connect: opts.clone(),
            server_id: 9500 + opts.port as u32 % 100,
            start: StartPosition::Offset(rust_mysql::BinlogOffset::new(
                start.clone(),
                gtids.clone(),
            )),
            blocking: false,
            ..Default::default()
        })
        .unwrap();
        let mut n_rows = 0;
        while let Some(ev) = stream.next_event().unwrap() {
            if let EventData::Rows(r) = &ev.data {
                if r.table.table == "g" {
                    n_rows += 1;
                }
            }
        }
        assert_eq!(n_rows, 2);
        let (now, now_gtids) = rust_mysql::cdc::server_position(&opts).unwrap();
        assert_eq!(stream.committed_offset().binlog_position, now);

        if gtid_on {
            assert_eq!(stream.committed_offset().gtid_set, now_gtids);
            // 첫 INSERT 까지 처리했다고 가정하고 GTID 로 재개 → 두 번째 INSERT 만 받아야 함
            let mut after_first = gtids.clone();
            let first_txn = now_gtids.subtract(&gtids);
            let (sid, ranges) = first_txn
                .iter()
                .next()
                .map(|(s, r)| (*s, r.to_vec()))
                .unwrap();
            after_first.add(rust_mysql::Gtid {
                sid,
                gno: ranges[0].start,
            });
            let events = collect_from(
                &opts,
                StartPosition::Gtid(after_first),
                9600 + opts.port as u32 % 100,
            );
            let rows = rows_events(&events, "g");
            assert_eq!(rows.len(), 1);
            assert_eq!(
                rows[0].rows[0].after.as_ref().unwrap()[0],
                Some(CellValue::Int(2))
            );
        }
        c.close();
    }
}

#[test]
fn reconnects_after_dump_thread_is_killed() {
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_rc").unwrap();
        c.execute("USE it_rc").unwrap();
        c.execute("DROP TABLE IF EXISTS r").unwrap();
        c.execute("CREATE TABLE r (id INT PRIMARY KEY)").unwrap();

        let server_id = 9700 + opts.port as u32 % 100;
        let mut stream = BinlogStream::connect(BinlogClientConfig {
            connect: opts.clone(),
            server_id,
            start: StartPosition::Current,
            blocking: true,
            heartbeat_interval: Some(Duration::from_secs(1)),
            ..Default::default()
        })
        .unwrap();

        let mut seen = Vec::new();
        let next_ids = |stream: &mut BinlogStream, want: usize, seen: &mut Vec<i64>| {
            while seen.len() < want {
                let ev = stream.next_event().unwrap().expect("blocking stream ended");
                if let EventData::Rows(rows) = ev.data {
                    for ch in rows.rows {
                        if let Some(Some(CellValue::Int(id))) =
                            ch.after.as_ref().map(|a| a[0].clone())
                        {
                            seen.push(id);
                        }
                    }
                }
            }
        };

        c.execute("INSERT INTO r VALUES (1)").unwrap();
        next_ids(&mut stream, 1, &mut seen);

        // 서버 쪽에서 dump 스레드 강제 종료
        let pl = c
            .query(
                "SELECT ID FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'",
            )
            .unwrap();
        assert!(!pl.rows.is_empty());
        for i in 0..pl.rows.len() {
            let _ = c.execute(&format!("KILL {}", pl.get_str(i, 0).unwrap()));
        }
        c.execute("INSERT INTO r VALUES (2), (3)").unwrap();
        c.execute("INSERT INTO r VALUES (4)").unwrap();

        next_ids(&mut stream, 4, &mut seen);
        assert_eq!(seen, vec![1, 2, 3, 4], "중복이나 누락 없이 이어져야 함");
        c.close();
    }
}

#[test]
fn ddl_without_use_and_commit_messages() {
    for opts in servers() {
        // USE 없이 db.table 형태로 실행
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_ddl").unwrap();
        c.execute("DROP TABLE IF EXISTS it_ddl.t").unwrap();
        c.execute("CREATE TABLE it_ddl.t (id INT PRIMARY KEY)")
            .unwrap();
        let (start, gtids) = rust_mysql::cdc::server_position(&opts).unwrap();
        c.execute("ALTER TABLE it_ddl.t ADD COLUMN v INT").unwrap();
        c.execute("INSERT INTO it_ddl.t VALUES (1, 2)").unwrap();
        c.execute("CREATE TABLE it_db.not_included (id INT)").ok();
        c.execute("DROP TABLE IF EXISTS it_db.not_included")
            .unwrap();

        let mut engine = CdcEngine::new(CdcConfig {
            connect: opts.clone(),
            server_id: 9800 + opts.port as u32 % 100,
            databases: vec!["it_ddl".into()],
            start_offset: Some(rust_mysql::BinlogOffset::new(start, gtids)),
            blocking: false,
            ..Default::default()
        });
        let mut msgs = Vec::new();
        engine
            .run(|m| {
                msgs.push(m);
                Ok(())
            })
            .unwrap();

        let changes: Vec<_> = msgs
            .iter()
            .filter_map(|m| match m {
                rust_mysql::CdcMessage::Change(c) => Some(c),
                _ => None,
            })
            .collect();
        assert_eq!(changes.len(), 2, "{:#?}", changes);
        assert_eq!(changes[0].op, OperationType::Ddl);
        assert_eq!(changes[0].database, "it_ddl");
        assert!(changes[0].query.as_ref().unwrap().contains("ADD COLUMN"));
        assert_eq!(changes[1].op, OperationType::Insert);
        assert_eq!(changes[1].get_after("v"), Some(&CellValue::Int(2)));

        // 마지막 메시지는 Commit 이고, 서버 현재 위치와 같아야 함 (오프셋이 뒤처지지 않음)
        let (now, _) = rust_mysql::cdc::server_position(&opts).unwrap();
        match msgs.last().unwrap() {
            rust_mysql::CdcMessage::Commit(off) => assert_eq!(off.binlog_position, now),
            other => panic!("last message should be Commit: {:?}", other),
        }
        c.close();
    }
}

#[cfg(feature = "tls")]
fn ssl_version(c: &mut Connection) -> String {
    let r = c.query("SHOW SESSION STATUS LIKE 'Ssl_version'").unwrap();
    r.get_str(0, 1).unwrap_or_default()
}

#[cfg(feature = "tls")]
/// 테스트용 CA: MYSQL_TEST_CA_DIR/<port>-ca.pem (서버의 /var/lib/mysql/ca.pem 복사본)
fn ca_path(opts: &ConnectOptions) -> Option<std::path::PathBuf> {
    let dir = std::env::var("MYSQL_TEST_CA_DIR").ok()?;
    let p = std::path::Path::new(&dir).join(format!("{}-ca.pem", opts.port));
    p.exists().then_some(p)
}

#[cfg(feature = "tls")]
#[test]
fn tls_modes() {
    use rust_mysql::protocol::{SslMode, SslOptions};
    for opts in servers() {
        let with = |mode: SslMode, ca: Option<std::path::PathBuf>| {
            let mut o = opts.clone();
            o.ssl = SslOptions {
                mode,
                ca,
                ..Default::default()
            };
            o
        };

        // Disabled: 평문
        let mut c = connect(&with(SslMode::Disabled, None));
        assert!(!c.is_tls());
        assert_eq!(ssl_version(&mut c), "");
        c.close();

        // Preferred(기본) / Required: 암호화
        for mode in [SslMode::Preferred, SslMode::Required] {
            let mut c = connect(&with(mode, None));
            assert!(c.is_tls(), "{:?}", mode);
            assert!(ssl_version(&mut c).starts_with("TLSv1."), "{:?}", mode);
            eprintln!("port {} {:?}: {:?}", opts.port, mode, c.tls_info());
            c.close();
        }

        // 서버 자체 서명 CA 는 공개 루트에 없으므로 검증 실패해야 함
        assert!(Connection::connect(&with(SslMode::VerifyCa, None)).is_err());

        if let Some(ca) = ca_path(&opts) {
            // 올바른 CA: 체인 검증 통과
            let mut c = connect(&with(SslMode::VerifyCa, Some(ca.clone())));
            assert!(c.is_tls());
            assert_eq!(c.query_first("SELECT 1").unwrap().as_deref(), Some("1"));
            c.close();
            // 자동 생성 인증서에는 127.0.0.1 이름이 없으므로 VERIFY_IDENTITY 는 실패해야 함
            let err = Connection::connect(&with(SslMode::VerifyIdentity, Some(ca)))
                .err()
                .unwrap();
            assert!(err.to_string().contains("TLS"), "{}", err);
        } else {
            eprintln!("MYSQL_TEST_CA_DIR 미설정: VERIFY_CA 성공 경로 생략");
        }
    }
}

#[cfg(feature = "tls")]
#[test]
fn tls_auth_paths_and_require_ssl() {
    use rust_mysql::protocol::{SslMode, SslOptions};
    for opts in servers() {
        let mut admin = connect(&opts);
        // 캐시가 빈 새 계정마다: TLS 면 평문 full auth, 평문 연결이면 RSA full auth
        for (i, mode) in [SslMode::Required, SslMode::Disabled]
            .into_iter()
            .enumerate()
        {
            let user = format!("tlsauth{}_{}", i, opts.port);
            admin
                .execute(&format!("DROP USER IF EXISTS '{}'@'%'", user))
                .unwrap();
            admin
                .execute(&format!(
                    "CREATE USER '{}'@'%' IDENTIFIED WITH caching_sha2_password BY 'pw-{}'",
                    user, i
                ))
                .unwrap();
            let mut o = opts.clone();
            o.user = user.clone();
            o.password = format!("pw-{}", i);
            o.ssl = SslOptions::with_mode(mode);
            let mut c = connect(&o);
            assert_eq!(c.is_tls(), mode == SslMode::Required);
            assert_eq!(
                c.query_first("SELECT CURRENT_USER()").unwrap().unwrap(),
                format!("{}@%", user)
            );
            c.close();
            admin.execute(&format!("DROP USER '{}'@'%'", user)).unwrap();
        }

        // REQUIRE SSL 계정: 평문 연결은 거부되어야 함
        let user = format!("reqssl_{}", opts.port);
        admin
            .execute(&format!("DROP USER IF EXISTS '{}'@'%'", user))
            .unwrap();
        admin
            .execute(&format!(
                "CREATE USER '{}'@'%' IDENTIFIED BY 'pw' REQUIRE SSL",
                user
            ))
            .unwrap();
        let mut o = opts.clone();
        o.user = user.clone();
        o.password = "pw".into();
        o.ssl = SslOptions::disabled();
        assert!(Connection::connect(&o).is_err());
        o.ssl = SslOptions::with_mode(SslMode::Required);
        connect(&o).close();
        admin.execute(&format!("DROP USER '{}'@'%'", user)).unwrap();
        admin.close();
    }
}

#[cfg(feature = "zstd")]
#[test]
fn compressed_transaction_payload() {
    use rust_mysql::binlog::event::PayloadCompression;
    for opts in servers() {
        let mut c = connect(&opts);
        c.execute("CREATE DATABASE IF NOT EXISTS it_zstd").unwrap();
        c.execute("USE it_zstd").unwrap();
        c.execute("DROP TABLE IF EXISTS z").unwrap();
        c.execute("CREATE TABLE z (id INT PRIMARY KEY, v VARCHAR(100))")
            .unwrap();
        let (start, gtids) = rust_mysql::cdc::server_position(&opts).unwrap();

        c.execute("SET SESSION binlog_transaction_compression = ON")
            .unwrap();
        c.execute("BEGIN").unwrap();
        for i in 0..200 {
            c.execute(&format!("INSERT INTO z VALUES ({}, REPEAT('x', 80))", i))
                .unwrap();
        }
        c.execute("UPDATE z SET v = 'changed' WHERE id = 7")
            .unwrap();
        c.execute("COMMIT").unwrap();

        // 저수준: TRANSACTION_PAYLOAD(ZSTD) 안의 이벤트가 풀려야 함
        let events = collect_from(
            &opts,
            StartPosition::Offset(rust_mysql::BinlogOffset::new(start.clone(), gtids.clone())),
            9900 + opts.port as u32 % 100,
        );
        let payload = events
            .iter()
            .find_map(|e| match &e.data {
                EventData::TransactionPayload(p) => Some(p),
                _ => None,
            })
            .expect("TRANSACTION_PAYLOAD event");
        assert_eq!(payload.compression, PayloadCompression::Zstd);
        assert!(payload.payload_size < payload.uncompressed_size);
        let inner = payload.events.as_ref().expect("decompressed events");
        let rows: usize = inner
            .iter()
            .filter_map(|e| match &e.data {
                EventData::Rows(r) => Some(r.rows.len()),
                _ => None,
            })
            .sum();
        assert_eq!(rows, 201);

        // CDC 엔진: 압축 여부와 무관하게 행 변경이 나와야 함
        let mut engine = CdcEngine::new(CdcConfig {
            connect: opts.clone(),
            server_id: 9950 + opts.port as u32 % 40,
            databases: vec!["it_zstd".into()],
            start_offset: Some(rust_mysql::BinlogOffset::new(start, gtids)),
            blocking: false,
            ..Default::default()
        });
        let mut changes = Vec::new();
        while let Some(ev) = engine.next_change().unwrap() {
            changes.push(ev);
        }
        assert_eq!(changes.len(), 201);
        assert_eq!(changes[200].op, OperationType::Update);
        assert_eq!(
            changes[200].get_after("v"),
            Some(&CellValue::String("changed".into()))
        );
        c.close();
    }
}
