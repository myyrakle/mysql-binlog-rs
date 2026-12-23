//! WRITE/UPDATE/DELETE ROWS 이벤트 (v1, v2) 및 PARTIAL_UPDATE_ROWS
//!
//! ```text
//! post-header: table_id(6) flags(2) [v2: extra_data_len(2) extra_data]
//! body:        column_count(lenenc) columns_before(bitmap) [update: columns_after(bitmap)]
//!              rows...
//! row image:   null_bitmap(present 컬럼 수 비트) values...
//! ```
//! PARTIAL_UPDATE_ROWS 는 after image 앞에 value_options(lenenc) 와 partial JSON 비트맵이 붙는다.

use super::constants::{column_type as ct, EventType};
use super::table_map::TableMapEvent;
use super::value::{decode_value, CellValue};
use crate::buf::{bit_set, count_bits, Reader};
use crate::error::{CdcError, Result};
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowsKind {
    Write,
    Update,
    Delete,
    /// UPDATE (JSON 부분 업데이트 포함 가능)
    PartialUpdate,
}

impl RowsKind {
    pub fn from_event_type(t: EventType) -> Option<(Self, u8)> {
        Some(match t {
            EventType::WriteRowsV1 => (RowsKind::Write, 1),
            EventType::UpdateRowsV1 => (RowsKind::Update, 1),
            EventType::DeleteRowsV1 => (RowsKind::Delete, 1),
            EventType::WriteRows => (RowsKind::Write, 2),
            EventType::UpdateRows => (RowsKind::Update, 2),
            EventType::DeleteRows => (RowsKind::Delete, 2),
            EventType::PartialUpdateRows => (RowsKind::PartialUpdate, 2),
            _ => return None,
        })
    }

    pub fn is_update(&self) -> bool {
        matches!(self, RowsKind::Update | RowsKind::PartialUpdate)
    }
}

/// 한 행의 이미지. 인덱스 = 컬럼 순서. `None` 은 이미지에 포함되지 않은 컬럼
/// (binlog_row_image=MINIMAL/NOBLOB), `Some(CellValue::Null)` 은 NULL 값.
pub type RowImage = Vec<Option<CellValue>>;

/// 변경된 행: (before, after)
#[derive(Debug, Clone, PartialEq)]
pub struct RowChange {
    pub before: Option<RowImage>,
    pub after: Option<RowImage>,
}

/// 파싱 전 단계의 rows 이벤트 헤더 (table_id 로 TABLE_MAP 을 찾기 위해 분리)
#[derive(Debug, Clone)]
pub struct RowsEventHeader {
    pub kind: RowsKind,
    pub version: u8,
    pub table_id: u64,
    pub flags: u16,
    pub extra_data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct RowsEvent {
    pub kind: RowsKind,
    pub version: u8,
    pub table_id: u64,
    pub flags: u16,
    pub extra_data: Vec<u8>,
    pub column_count: usize,
    pub columns_before: Vec<u8>,
    pub columns_after: Option<Vec<u8>>,
    pub table: Arc<TableMapEvent>,
    pub rows: Vec<RowChange>,
}

impl RowsEventHeader {
    /// post-header 만 읽고, 나머지 body 의 시작 위치를 반환
    pub fn parse<'a>(
        r: &mut Reader<'a>,
        kind: RowsKind,
        version: u8,
        table_id_len: usize,
    ) -> Result<Self> {
        let table_id = r.uint_le(table_id_len)?;
        let flags = r.u16()?;
        let mut extra_data = Vec::new();
        if version == 2 {
            let extra_len = r.u16()? as usize;
            if extra_len < 2 {
                return Err(CdcError::parse("invalid rows event extra data length"));
            }
            extra_data = r.take(extra_len - 2)?.to_vec();
        }
        Ok(RowsEventHeader {
            kind,
            version,
            table_id,
            flags,
            extra_data,
        })
    }
}

impl RowsEvent {
    pub fn parse_body(
        header: RowsEventHeader,
        r: &mut Reader,
        table: Arc<TableMapEvent>,
    ) -> Result<Self> {
        let column_count = r.lenenc_int()? as usize;
        if column_count != table.column_count() {
            return Err(CdcError::parse(format!(
                "rows event column count {} != table map {} ({})",
                column_count,
                table.column_count(),
                table.full_name()
            )));
        }
        let bitmap_len = column_count.div_ceil(8);
        let columns_before = r.take(bitmap_len)?.to_vec();
        let columns_after = if header.kind.is_update() {
            Some(r.take(bitmap_len)?.to_vec())
        } else {
            None
        };

        let mut rows = Vec::new();
        while !r.is_empty() {
            let change = match header.kind {
                RowsKind::Write => RowChange {
                    before: None,
                    after: Some(read_image(r, &table, &columns_before, false)?),
                },
                RowsKind::Delete => RowChange {
                    before: Some(read_image(r, &table, &columns_before, false)?),
                    after: None,
                },
                RowsKind::Update | RowsKind::PartialUpdate => {
                    let before = read_image(r, &table, &columns_before, false)?;
                    let after_cols = columns_after.as_deref().unwrap_or(&[]);
                    let after = read_image(
                        r,
                        &table,
                        after_cols,
                        header.kind == RowsKind::PartialUpdate,
                    )?;
                    RowChange {
                        before: Some(before),
                        after: Some(after),
                    }
                }
            };
            rows.push(change);
        }

        Ok(RowsEvent {
            kind: header.kind,
            version: header.version,
            table_id: header.table_id,
            flags: header.flags,
            extra_data: header.extra_data,
            column_count,
            columns_before,
            columns_after,
            table,
            rows,
        })
    }

    /// 컬럼 이름 (FULL metadata 가 없으면 `@0`, `@1` ...)
    pub fn column_name(&self, i: usize) -> String {
        self.table
            .columns
            .get(i)
            .and_then(|c| c.name.clone())
            .unwrap_or_else(|| format!("@{}", i))
    }
}

/// row 이미지 하나 읽기
fn read_image(
    r: &mut Reader,
    table: &TableMapEvent,
    present: &[u8],
    shared_image: bool,
) -> Result<RowImage> {
    let n = table.column_count();

    // PARTIAL_UPDATE_ROWS: value_options + partial JSON 비트맵 (테이블의 JSON 컬럼마다 1비트)
    let mut partial_bits: Option<&[u8]> = None;
    if shared_image {
        let value_options = r.lenenc_int()?;
        const PARTIAL_JSON_UPDATES: u64 = 1;
        if value_options & PARTIAL_JSON_UPDATES != 0 {
            let json_cols = table.json_column_count();
            partial_bits = Some(r.take(json_cols.div_ceil(8))?);
        }
    }

    let present_count = count_bits(present, n);
    let null_bitmap = r.take(present_count.div_ceil(8))?;

    let mut image = Vec::with_capacity(n);
    let mut present_idx = 0;
    let mut json_idx = 0;
    for (i, col) in table.columns.iter().enumerate() {
        let is_json = col.real_type == ct::JSON;
        if !bit_set(present, i) {
            image.push(None);
            if is_json {
                json_idx += 1;
            }
            continue;
        }
        let is_null = bit_set(null_bitmap, present_idx);
        present_idx += 1;

        let partial = is_json && partial_bits.map(|b| bit_set(b, json_idx)).unwrap_or(false);
        if is_json {
            json_idx += 1;
        }

        if is_null {
            image.push(Some(CellValue::Null));
        } else {
            let v = decode_value(r, col, partial).map_err(|e| {
                CdcError::parse(format!(
                    "{} column {} ({}): {}",
                    table.full_name(),
                    col.name.clone().unwrap_or_else(|| format!("@{}", i)),
                    col.type_name(),
                    e
                ))
            })?;
            image.push(Some(v));
        }
    }
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binlog::table_map::ColumnInfo;
    use crate::buf::WriteExt;

    fn table() -> Arc<TableMapEvent> {
        let mut cols = vec![
            ColumnInfo::new(0, ct::LONG, vec![]),
            ColumnInfo::new(1, ct::VARCHAR, vec![0x20, 0x00]),
        ];
        cols[0].name = Some("id".into());
        Arc::new(TableMapEvent {
            table_id: 7,
            flags: 0,
            database: "db".into(),
            table: "t".into(),
            columns: cols,
            has_column_names: false,
            has_signedness: false,
            primary_key: vec![],
        })
    }

    #[test]
    fn parses_update_rows_v2() {
        let mut b = Vec::new();
        b.extend_from_slice(&[7, 0, 0, 0, 0, 0]);
        b.put_u16(1);
        b.put_u16(2); // extra data 없음
        b.put_lenenc_int(2);
        b.put_u8(0b11);
        b.put_u8(0b11);
        // before: id=1, name=NULL
        b.put_u8(0b10);
        b.extend_from_slice(&1i32.to_le_bytes());
        // after: id=1, name="hi"
        b.put_u8(0b00);
        b.extend_from_slice(&1i32.to_le_bytes());
        b.extend_from_slice(b"\x02hi");

        let mut r = Reader::new(&b);
        let h = RowsEventHeader::parse(&mut r, RowsKind::Update, 2, 6).unwrap();
        assert_eq!(h.table_id, 7);
        let ev = RowsEvent::parse_body(h, &mut r, table()).unwrap();
        assert_eq!(ev.rows.len(), 1);
        let row = &ev.rows[0];
        assert_eq!(
            row.before.as_ref().unwrap(),
            &vec![Some(CellValue::Int(1)), Some(CellValue::Null)]
        );
        assert_eq!(
            row.after.as_ref().unwrap()[1],
            Some(CellValue::String("hi".into()))
        );
        assert_eq!(ev.column_name(0), "id");
        assert_eq!(ev.column_name(1), "@1");
    }

    #[test]
    fn minimal_image_marks_missing_columns() {
        let mut b = Vec::new();
        b.extend_from_slice(&[7, 0, 0, 0, 0, 0]);
        b.put_u16(0);
        b.put_u16(2);
        b.put_lenenc_int(2);
        b.put_u8(0b01); // id 만
        b.put_u8(0);
        b.extend_from_slice(&5i32.to_le_bytes());
        let mut r = Reader::new(&b);
        let h = RowsEventHeader::parse(&mut r, RowsKind::Delete, 2, 6).unwrap();
        let ev = RowsEvent::parse_body(h, &mut r, table()).unwrap();
        assert_eq!(
            ev.rows[0].before.as_ref().unwrap(),
            &vec![Some(CellValue::Int(5)), None]
        );
    }
}
