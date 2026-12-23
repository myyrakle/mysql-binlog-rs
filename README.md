# MySQL Binlog CDC — 순수 Rust 구현

MySQL 복제 프로토콜로 binlog 를 직접 받아 행 단위 변경 이벤트(CDC)로 변환합니다.
프로토콜, 인증 암호(SHA-1/SHA-256/RSA-OAEP), CRC32, JSON, binlog 디코딩은 모두 표준 라이브러리만으로
구현했습니다. 외부 크레이트는 선택 기능 두 가지에만 씁니다.

| feature | 기본 | 의존성 | 용도 |
| --- | --- | --- | --- |
| `tls` | O | `rustls`(ring), `webpki-roots` | TLS 연결 (시스템 OpenSSL 불필요) |
| `zstd` | O | `ruzstd` (순수 Rust) | `binlog_transaction_compression=ON` 압축 트랜잭션 해제 |

`cargo build --no-default-features` 로 빌드하면 외부 크레이트가 하나도 없습니다
(이 경우 TLS 는 `Preferred` 일 때 평문으로 동작하고, 압축 트랜잭션은 `Unsupported` 에러).

## 구성

| 모듈 | 내용 |
| --- | --- |
| `protocol` | 패킷 프레이밍(16MB 분할 포함), 핸드셰이크, TLS(SSLRequest → rustls), `mysql_native_password` / `caching_sha2_password` / `sha256_password` / `mysql_clear_password`(TLS 전용) 인증, AuthSwitch, 텍스트 쿼리. TLS 가 없으면 RSA 공개키로 full auth |
| `client` | replica 로 동작: 체크섬 협상, heartbeat, `COM_REGISTER_SLAVE`, `COM_BINLOG_DUMP` / `COM_BINLOG_DUMP_GTID`, 위치·GTID 추적, 자동 재접속(중복 없이 이어 받기) |
| `binlog` | binlog v4 이벤트 디코딩: FORMAT_DESCRIPTION, CRC32 검증, ROTATE, QUERY, XID, GTID/ANONYMOUS_GTID, PREVIOUS_GTIDS, TABLE_MAP(optional metadata 포함), WRITE/UPDATE/DELETE ROWS v1·v2, PARTIAL_UPDATE_ROWS(JSON diff), ROWS_QUERY, HEARTBEAT v1·v2, XA_PREPARE, TRANSACTION_PAYLOAD(비압축·ZSTD) 등 |
| `binlog::value` | 모든 컬럼 타입: 정수(signed/unsigned), FLOAT/DOUBLE, DECIMAL, DATE/TIME/DATETIME/TIMESTAMP(소수초), YEAR, CHAR/VARCHAR/BINARY, TEXT/BLOB, ENUM, SET, BIT, JSON(바이너리 JSONB), GEOMETRY, VECTOR |
| `binlog::file` | 로컬 binlog 파일(`mysql-bin.00000N`) 읽기 |
| `cdc` | 일관된 스냅샷 + 스트리밍, 테이블 필터, 컬럼 이름 보강, `ChangeEvent` / 커밋 오프셋 |
| `gtid`, `offset` | GTID 집합 연산·인코딩, 재시작 오프셋 저장/로드 |

```
MySQL ──(복제 프로토콜)──▶ BinlogStream ──▶ EventDecoder ──▶ CdcEngine ──▶ CdcMessage
                          (client.rs)       (binlog/)        (cdc.rs)     ├─ Change(ChangeEvent)
                                                                          └─ Commit(BinlogOffset)
```

## 사용법

### CDC 엔진

```rust
use rust_mysql::{BinlogOffset, CdcConfig, CdcEngine, CdcMessage, ConnectOptions, SnapshotMode};

let config = CdcConfig {
    connect: ConnectOptions {
        host: "localhost".into(),
        port: 3306,
        user: "cdc".into(),
        password: "secret".into(),
        ..Default::default()
    },
    server_id: 65535,                       // 다른 replica 와 겹치지 않게
    databases: vec!["testdb".into()],
    tables: None,                           // Some(vec!["testdb.users".into()])
    snapshot_mode: SnapshotMode::Initial,
    start_offset: BinlogOffset::load("cdc.offset")?, // 있으면 이어서
    ..Default::default()
};

let mut engine = CdcEngine::new(config);
engine.run(|msg| {
    match msg {
        CdcMessage::Change(ev) => println!("{}", ev.to_json()),
        // 트랜잭션 커밋마다 오프셋 저장 → 재시작 시 정확히 이어 받음
        CdcMessage::Commit(offset) => offset.save("cdc.offset")?,
    }
    Ok(())
})?;
```

출력 예:

```json
{"op":"UPDATE","db":"testdb","table":"users","before":{"id":1,"name":"a"},"after":{"id":1,"name":"b"},
 "pk":["id"],"ts_sec":1731493800,"gtid":"3e11fa47-71ca-11e1-9e33-c80aa9429562:23",
 "source":{"server_id":65535,"file":"mysql-bin.000003","pos":4521,...}}
```

### 저수준 binlog 스트림

```rust
use rust_mysql::client::{BinlogClientConfig, BinlogStream, StartPosition};
use rust_mysql::EventData;

let stream = BinlogStream::connect(BinlogClientConfig {
    connect: opts,
    start: StartPosition::Current,   // Earliest | Position(..) | Offset(..) | Gtid(..)
    ..Default::default()
})?;
for ev in stream {
    if let EventData::Rows(rows) = ev?.data {
        println!("{:?} {} {} rows", rows.kind, rows.table.full_name(), rows.rows.len());
    }
}
```

### TLS

```rust
use rust_mysql::protocol::{SslMode, SslOptions};

let opts = ConnectOptions {
    ssl: SslOptions {
        mode: SslMode::VerifyCa,              // Disabled | Preferred(기본) | Required | VerifyCa | VerifyIdentity
        ca: Some("/etc/mysql/ca.pem".into()), // 없으면 webpki 공개 루트 인증서
        cert: None,                           // REQUIRE X509 계정이면 클라이언트 인증서/키
        key: None,
        server_name: None,                    // 인증서 검증용 이름 (기본: host)
    },
    ..Default::default()
};
```

의미는 MySQL `--ssl-mode` 와 같습니다. `Preferred`/`Required` 는 암호화만 하고 인증서는 검증하지 않으며,
`VerifyCa` 는 체인만, `VerifyIdentity` 는 체인과 호스트 이름까지 검증합니다.
실행 파일/예제는 `DB_SSL_MODE`, `DB_SSL_CA`, `DB_SSL_CERT`, `DB_SSL_KEY` 환경 변수로 설정합니다.

### 실행 파일 / 예제

```bash
# CDC: JSON 한 줄씩 출력, 커밋 오프셋은 ./cdc.offset 에 저장
DB_HOST=localhost DB_PORT=3306 DB_USER=root DB_PASSWORD=rootpassword DB_NAME=testdb cargo run --release

# mysqlbinlog 처럼 이벤트 덤프
cargo run --example binlog_dump -- file /var/lib/mysql/mysql-bin.000001
DB_PASSWORD=rootpassword cargo run --example binlog_dump -- stream earliest
```

## 서버 요구 사항

- `log_bin=ON`, `binlog_format=ROW`
- 권장: `binlog_row_image=FULL`, `binlog_row_metadata=FULL`(컬럼 이름·ENUM 값·PK 가 binlog 에 기록됨)
- 계정 권한: `REPLICATION SLAVE`, `REPLICATION CLIENT`, `SELECT`, 스냅샷 잠금용 `RELOAD`

`binlog_row_metadata=MINIMAL` 이면 컬럼 이름 등을 `information_schema` 의 **현재** 스키마로 보강합니다.
과거 binlog 를 재생하는 동안 DDL 이 있었다면 이름이 어긋날 수 있으므로 FULL 을 권장합니다.

## 테스트

```bash
cargo test                                  # 단위 테스트

cargo test --no-default-features            # 외부 크레이트 없는 빌드

docker-compose up -d                        # MySQL 8.0 (GTID ON)
docker cp rust_mysql_cdc_test:/var/lib/mysql/ca.pem /tmp/mysql-ca/3306-ca.pem   # VERIFY_CA 테스트용 (선택)
MYSQL_TEST_PORTS=3306 MYSQL_TEST_CA_DIR=/tmp/mysql-ca \
  cargo test --test mysql_integration -- --test-threads=1
```

통합 테스트는 MySQL 8.0(GTID, native 인증, MINIMAL metadata)과 8.4(caching_sha2, FULL metadata)에서 다음을 검증합니다.
모든 컬럼 타입 디코딩, 스냅샷/스트리밍 값 일치, 20MB 행(다중 패킷), partial JSON, GTID 재개,
dump 스레드 강제 종료 후 중복·누락 없는 재접속, `USE` 없는 DDL 감지와 커밋 오프셋,
TLS 모드별 동작과 인증서 검증, TLS 위 caching_sha2 full auth, `REQUIRE SSL` 계정, ZSTD 압축 트랜잭션.

## 제한 사항

- TLS 암호 백엔드는 `ring` 입니다 (post-quantum 키 교환 없음. MySQL 서버와의 TLS 에는 영향 없음).
- tagged GTID(MySQL 8.3+, `GTID_TAGGED_LOG_EVENT`)는 원시 이벤트로만 전달됩니다.
- MariaDB 는 파일/위치 기반 스트리밍만 고려했습니다 (MariaDB GTID 이벤트는 해석하지 않음).
- 스냅샷은 테이블별 `SELECT *` 를 스트리밍으로 읽습니다 (청크 분할·병렬 처리 없음).
