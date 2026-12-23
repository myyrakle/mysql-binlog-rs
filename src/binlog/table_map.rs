//! TABLE_MAP 이벤트
//!
//! Rows 이벤트 앞에 항상 나오며, table_id 와 (스키마, 테이블, 컬럼 타입/메타데이터) 를 연결한다.
//! MySQL 8.0.1+ 에서는 `binlog_row_metadata` 에 따라 optional metadata 가 붙는다:
//! - MINIMAL(기본): signedness, 문자셋, geometry 타입
//! - FULL: + 컬럼 이름, ENUM/SET 값 목록, primary key, visibility

use super::constants::column_type as ct;
use crate::buf::{bit_set, bit_set_msb, Reader};
use crate::error::Result;

/// 컬럼 하나의 타입 정보
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnInfo {
    /// 테이블 내 컬럼 순서 (0부터)
    pub index: usize,
    /// TABLE_MAP 에 기록된 타입
    pub raw_type: u8,
    /// 실제 타입 (STRING 으로 기록된 ENUM/SET 을 풀어낸 값)
    pub real_type: u8,
    /// 타입별 메타데이터
    pub meta: Vec<u8>,
    /// CHAR 컬럼 최대 바이트 길이 (STRING 타입에서만 의미 있음)
    pub max_length: usize,
    pub nullable: bool,
    pub unsigned: bool,
    /// collation 번호 (63 = binary)
    pub collation: Option<u64>,
    /// BLOB 계열이 TEXT 인지 (외부 스키마 정보로 보완할 때 사용)
    pub is_text: Option<bool>,
    pub name: Option<String>,
    pub enum_values: Option<Vec<String>>,
    pub set_values: Option<Vec<String>>,
    pub geometry_type: Option<u64>,
    pub is_primary_key: bool,
    pub visible: bool,
}

impl ColumnInfo {
    pub fn new(index: usize, raw_type: u8, meta: Vec<u8>) -> Self {
        let mut real_type = raw_type;
        let mut max_length = 0;

        match raw_type {
            // DATE 는 row 기반 복제 이전부터 쓰이지 않으므로 NEWDATE 로 취급
            ct::DATE => real_type = ct::NEWDATE,
            ct::STRING => {
                let b0 = *meta.first().unwrap_or(&0) as usize;
                let b1 = *meta.get(1).unwrap_or(&0) as usize;
                if b0 != 0 {
                    if (b0 & 0x30) != 0x30 {
                        // 긴 CHAR: 길이 상위 비트가 real_type 에 섞여 있음 (MySQL bug #37426)
                        max_length = b1 | (((b0 & 0x30) ^ 0x30) << 4);
                        real_type = (b0 | 0x30) as u8;
                    } else {
                        max_length = b1;
                        real_type = b0 as u8;
                    }
                } else {
                    max_length = u16::from_le_bytes([b0 as u8, b1 as u8]) as usize;
                }
            }
            _ => {}
        }

        ColumnInfo {
            index,
            raw_type,
            real_type,
            meta,
            max_length,
            nullable: true,
            unsigned: false,
            collation: None,
            is_text: None,
            name: None,
            enum_values: None,
            set_values: None,
            geometry_type: None,
            is_primary_key: false,
            visible: true,
        }
    }

    pub fn type_name(&self) -> &'static str {
        ct::name(self.real_type)
    }
}

/// 타입별 메타데이터 길이 (TABLE_MAP 의 metadata 블록에서 차지하는 바이트 수)
fn metadata_len(t: u8, data: &[u8]) -> usize {
    match t {
        ct::TINY_BLOB
        | ct::BLOB
        | ct::MEDIUM_BLOB
        | ct::LONG_BLOB
        | ct::DOUBLE
        | ct::FLOAT
        | ct::GEOMETRY
        | ct::TIME2
        | ct::DATETIME2
        | ct::TIMESTAMP2
        | ct::JSON
        | ct::VECTOR => 1,
        ct::VARCHAR | ct::NEWDECIMAL | ct::SET | ct::ENUM | ct::STRING | ct::BIT => 2,
        // 함수형 인덱스용 typed array: 내부 타입 1바이트 + 내부 타입 메타
        ct::TYPED_ARRAY => match data.first() {
            Some(inner) => {
                1 + if *inner == ct::VARCHAR {
                    3
                } else {
                    metadata_len(*inner, &data[1..])
                }
            }
            None => 0,
        },
        _ => 0,
    }
}

/// optional metadata 필드 타입
mod opt_meta {
    pub const SIGNEDNESS: u8 = 1;
    pub const DEFAULT_CHARSET: u8 = 2;
    pub const COLUMN_CHARSET: u8 = 3;
    pub const COLUMN_NAME: u8 = 4;
    pub const SET_STR_VALUE: u8 = 5;
    pub const ENUM_STR_VALUE: u8 = 6;
    pub const GEOMETRY_TYPE: u8 = 7;
    pub const SIMPLE_PRIMARY_KEY: u8 = 8;
    pub const PRIMARY_KEY_WITH_PREFIX: u8 = 9;
    pub const ENUM_AND_SET_DEFAULT_CHARSET: u8 = 10;
    pub const ENUM_AND_SET_COLUMN_CHARSET: u8 = 11;
    pub const COLUMN_VISIBILITY: u8 = 12;
}

#[derive(Debug, Clone, PartialEq)]
pub struct TableMapEvent {
    pub table_id: u64,
    pub flags: u16,
    pub database: String,
    pub table: String,
    pub columns: Vec<ColumnInfo>,
    /// FULL row metadata 로 컬럼 이름을 받았는지 여부
    pub has_column_names: bool,
    /// optional metadata 로 signedness 를 받았는지 여부
    pub has_signedness: bool,
    /// primary key 컬럼 인덱스 (FULL row metadata 일 때만)
    pub primary_key: Vec<usize>,
}

impl TableMapEvent {
    /// `table_id_len`: 6 (기본) 또는 4 (아주 오래된 서버)
    pub fn parse(data: &[u8], table_id_len: usize) -> Result<Self> {
        let mut r = Reader::new(data);
        let table_id = r.uint_le(table_id_len)?;
        let flags = r.u16()?;
        let db_len = r.u8()? as usize;
        let database = String::from_utf8_lossy(r.take(db_len)?).into_owned();
        r.u8()?; // NUL
        let tbl_len = r.u8()? as usize;
        let table = String::from_utf8_lossy(r.take(tbl_len)?).into_owned();
        r.u8()?; // NUL

        let column_count = r.lenenc_int()? as usize;
        let types = r.take(column_count)?.to_vec();
        let meta_block = r.lenenc_bytes()?;
        let null_bitmap = r.take(column_count.div_ceil(8))?;

        let mut columns = Vec::with_capacity(column_count);
        let mut offset = 0;
        for (i, t) in types.iter().enumerate() {
            let rest = meta_block.get(offset..).unwrap_or(&[]);
            let len = metadata_len(*t, rest).min(rest.len());
            let mut col = ColumnInfo::new(i, *t, rest[..len].to_vec());
            col.nullable = bit_set(null_bitmap, i);
            columns.push(col);
            offset += len;
        }

        let mut ev = TableMapEvent {
            table_id,
            flags,
            database,
            table,
            columns,
            has_column_names: false,
            has_signedness: false,
            primary_key: Vec::new(),
        };
        ev.apply_optional_metadata(r.rest())?;
        Ok(ev)
    }

    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// "db.table"
    pub fn full_name(&self) -> String {
        format!("{}.{}", self.database, self.table)
    }

    fn indices_where(&self, f: impl Fn(&ColumnInfo) -> bool) -> Vec<usize> {
        self.columns
            .iter()
            .enumerate()
            .filter(|(_, c)| f(c))
            .map(|(i, _)| i)
            .collect()
    }

    fn apply_optional_metadata(&mut self, data: &[u8]) -> Result<()> {
        let mut r = Reader::new(data);
        while !r.is_empty() {
            let t = r.u8()?;
            let len = r.lenenc_int()? as usize;
            let value = r.take(len)?;
            let mut v = Reader::new(value);

            match t {
                opt_meta::SIGNEDNESS => {
                    let numeric = self.indices_where(|c| ct::is_numeric(c.real_type));
                    for (bit, idx) in numeric.into_iter().enumerate() {
                        self.columns[idx].unsigned = bit_set_msb(value, bit);
                    }
                    self.has_signedness = true;
                }
                opt_meta::DEFAULT_CHARSET => {
                    let cols = self.indices_where(|c| ct::is_character(c.real_type));
                    self.apply_default_charset(&mut v, &cols)?;
                }
                opt_meta::COLUMN_CHARSET => {
                    let cols = self.indices_where(|c| ct::is_character(c.real_type));
                    for idx in cols {
                        self.columns[idx].collation = Some(v.lenenc_int()?);
                    }
                }
                opt_meta::ENUM_AND_SET_DEFAULT_CHARSET => {
                    let cols = self.indices_where(|c| ct::is_enum_or_set(c.real_type));
                    self.apply_default_charset(&mut v, &cols)?;
                }
                opt_meta::ENUM_AND_SET_COLUMN_CHARSET => {
                    let cols = self.indices_where(|c| ct::is_enum_or_set(c.real_type));
                    for idx in cols {
                        self.columns[idx].collation = Some(v.lenenc_int()?);
                    }
                }
                opt_meta::COLUMN_NAME => {
                    for col in self.columns.iter_mut() {
                        if v.is_empty() {
                            break;
                        }
                        col.name = Some(v.lenenc_string()?);
                    }
                    self.has_column_names = true;
                }
                opt_meta::SET_STR_VALUE | opt_meta::ENUM_STR_VALUE => {
                    let target = if t == opt_meta::SET_STR_VALUE {
                        ct::SET
                    } else {
                        ct::ENUM
                    };
                    for idx in self.indices_where(|c| c.real_type == target) {
                        let n = v.lenenc_int()? as usize;
                        let mut names = Vec::with_capacity(n);
                        for _ in 0..n {
                            names.push(v.lenenc_string()?);
                        }
                        if target == ct::SET {
                            self.columns[idx].set_values = Some(names);
                        } else {
                            self.columns[idx].enum_values = Some(names);
                        }
                    }
                }
                opt_meta::GEOMETRY_TYPE => {
                    for idx in self.indices_where(|c| c.real_type == ct::GEOMETRY) {
                        self.columns[idx].geometry_type = Some(v.lenenc_int()?);
                    }
                }
                opt_meta::SIMPLE_PRIMARY_KEY => {
                    while !v.is_empty() {
                        let idx = v.lenenc_int()? as usize;
                        self.mark_pk(idx);
                    }
                }
                opt_meta::PRIMARY_KEY_WITH_PREFIX => {
                    while !v.is_empty() {
                        let idx = v.lenenc_int()? as usize;
                        let _prefix = v.lenenc_int()?;
                        self.mark_pk(idx);
                    }
                }
                opt_meta::COLUMN_VISIBILITY => {
                    for (i, col) in self.columns.iter_mut().enumerate() {
                        col.visible = bit_set_msb(value, i);
                    }
                }
                // 알 수 없는 필드는 TLV 이므로 건너뛸 수 있다
                _ => {}
            }
        }
        Ok(())
    }

    /// DEFAULT_CHARSET: 기본 collation + (대상 컬럼 중 순번, collation) 예외 목록
    fn apply_default_charset(&mut self, v: &mut Reader, cols: &[usize]) -> Result<()> {
        let default = v.lenenc_int()?;
        for idx in cols {
            self.columns[*idx].collation = Some(default);
        }
        while !v.is_empty() {
            let nth = v.lenenc_int()? as usize;
            let collation = v.lenenc_int()?;
            if let Some(idx) = cols.get(nth) {
                self.columns[*idx].collation = Some(collation);
            }
        }
        Ok(())
    }

    fn mark_pk(&mut self, idx: usize) {
        if let Some(c) = self.columns.get_mut(idx) {
            c.is_primary_key = true;
            self.primary_key.push(idx);
        }
    }

    /// 테이블의 JSON 컬럼 수 (partial JSON 비트맵 크기 계산용)
    pub fn json_column_count(&self) -> usize {
        self.columns
            .iter()
            .filter(|c| c.real_type == ct::JSON)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buf::WriteExt;

    /// testdb.users (id INT UNSIGNED PK, name VARCHAR(255), price DECIMAL(10,2), kind ENUM('a','b'))
    fn sample(with_full_meta: bool) -> Vec<u8> {
        let mut b = Vec::new();
        b.extend_from_slice(&[0x2a, 0, 0, 0, 0, 0]); // table_id 42
        b.put_u16(1);
        b.put_u8(6);
        b.extend_from_slice(b"testdb\0");
        b.put_u8(5);
        b.extend_from_slice(b"users\0");
        b.put_lenenc_int(4);
        b.extend_from_slice(&[ct::LONG, ct::VARCHAR, ct::NEWDECIMAL, ct::STRING]);
        let meta = [0xfc, 0x03, 10, 2, 0xf7, 1];
        b.put_lenenc_bytes(&meta);
        b.put_u8(0b0000_1110); // id NOT NULL
                               // SIGNEDNESS: numeric = id, price → id unsigned
        b.put_u8(opt_meta::SIGNEDNESS);
        b.put_lenenc_bytes(&[0b1000_0000]);
        // DEFAULT_CHARSET: 255, 예외 없음
        let mut cs = Vec::new();
        cs.put_lenenc_int(255);
        b.put_u8(opt_meta::DEFAULT_CHARSET);
        b.put_lenenc_bytes(&cs);
        if with_full_meta {
            let mut names = Vec::new();
            for n in ["id", "name", "price", "kind"] {
                names.put_lenenc_bytes(n.as_bytes());
            }
            b.put_u8(opt_meta::COLUMN_NAME);
            b.put_lenenc_bytes(&names);
            let mut enums = Vec::new();
            enums.put_lenenc_int(2);
            enums.put_lenenc_bytes(b"a");
            enums.put_lenenc_bytes(b"b");
            b.put_u8(opt_meta::ENUM_STR_VALUE);
            b.put_lenenc_bytes(&enums);
            b.put_u8(opt_meta::SIMPLE_PRIMARY_KEY);
            b.put_lenenc_bytes(&[0]);
        }
        b
    }

    #[test]
    fn parses_minimal_metadata() {
        let tm = TableMapEvent::parse(&sample(false), 6).unwrap();
        assert_eq!(tm.table_id, 42);
        assert_eq!(tm.full_name(), "testdb.users");
        assert_eq!(tm.columns.len(), 4);
        assert!(tm.columns[0].unsigned);
        assert!(!tm.columns[0].nullable);
        assert!(!tm.columns[2].unsigned);
        assert_eq!(tm.columns[1].meta, vec![0xfc, 0x03]);
        assert_eq!(tm.columns[1].collation, Some(255));
        assert_eq!(tm.columns[3].real_type, ct::ENUM);
        assert_eq!(tm.columns[3].collation, None);
        assert!(!tm.has_column_names);
    }

    #[test]
    fn parses_full_metadata() {
        let tm = TableMapEvent::parse(&sample(true), 6).unwrap();
        assert!(tm.has_column_names);
        assert_eq!(tm.columns[2].name.as_deref(), Some("price"));
        assert_eq!(
            tm.columns[3].enum_values,
            Some(vec!["a".to_string(), "b".to_string()])
        );
        assert_eq!(tm.primary_key, vec![0]);
        assert!(tm.columns[0].is_primary_key);
    }
}
