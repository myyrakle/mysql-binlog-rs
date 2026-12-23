//! Row 이미지의 컬럼 값 디코딩
//!
//! TABLE_MAP 이벤트가 알려주는 컬럼 타입·메타데이터를 이용해 바이너리 값을 해석한다.

use super::constants::column_type as ct;
use super::decimal::read_decimal;
use super::jsonb::{self, JsonDiff};
use super::table_map::ColumnInfo;
use crate::buf::Reader;
use crate::error::{CdcError, Result};
use crate::json::JsonValue;
use std::fmt;

/// 컬럼 값
#[derive(Debug, Clone, PartialEq)]
pub enum CellValue {
    Null,
    /// 부호 있는 정수 (TINYINT ~ BIGINT)
    Int(i64),
    /// 부호 없는 정수 (UNSIGNED)
    UInt(u64),
    Float(f32),
    Double(f64),
    /// DECIMAL (정밀도 보존을 위해 문자열)
    Decimal(String),
    /// 문자 데이터
    String(String),
    /// 바이너리 데이터 (BINARY/VARBINARY/BLOB 또는 UTF-8 이 아닌 문자열)
    Bytes(Vec<u8>),
    Year(u16),
    Date {
        year: u16,
        month: u8,
        day: u8,
    },
    Time {
        negative: bool,
        hours: u32,
        minutes: u8,
        seconds: u8,
        micros: u32,
        fsp: u8,
    },
    DateTime {
        year: u16,
        month: u8,
        day: u8,
        hour: u8,
        minute: u8,
        second: u8,
        micros: u32,
        fsp: u8,
    },
    /// TIMESTAMP: UTC 기준 epoch 초 + 마이크로초
    Timestamp {
        seconds: i64,
        micros: u32,
        fsp: u8,
    },
    /// BIT(n) — 최대 64비트
    Bit {
        value: u64,
        bits: u16,
    },
    /// ENUM: 1부터 시작하는 인덱스 (0 은 빈 값). 이름은 FULL row metadata 가 있을 때만.
    Enum {
        index: u16,
        value: Option<String>,
    },
    /// SET: 비트마스크. 이름은 FULL row metadata 가 있을 때만.
    Set {
        bits: u64,
        values: Option<Vec<String>>,
    },
    Json(JsonValue),
    /// binlog_row_value_options=PARTIAL_JSON 일 때의 부분 업데이트
    JsonDiff(Vec<JsonDiff>),
    /// GEOMETRY (WKB, 앞 4바이트 SRID)
    Geometry(Vec<u8>),
    /// VECTOR (MySQL 9)
    Vector(Vec<f32>),
}

impl CellValue {
    pub fn is_null(&self) -> bool {
        matches!(self, CellValue::Null)
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            CellValue::Int(v) => Some(*v),
            CellValue::UInt(v) => i64::try_from(*v).ok(),
            CellValue::Year(v) => Some(*v as i64),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            CellValue::String(s) | CellValue::Decimal(s) => Some(s),
            CellValue::Enum { value: Some(s), .. } => Some(s),
            _ => None,
        }
    }

    /// JSON 표현
    pub fn to_json(&self) -> JsonValue {
        match self {
            CellValue::Null => JsonValue::Null,
            CellValue::Int(v) => JsonValue::Int(*v),
            CellValue::UInt(v) => JsonValue::UInt(*v),
            CellValue::Float(v) => JsonValue::Float(*v as f64),
            CellValue::Double(v) => JsonValue::Float(*v),
            CellValue::Decimal(v) => JsonValue::String(v.clone()),
            CellValue::String(v) => JsonValue::String(v.clone()),
            CellValue::Bytes(v) | CellValue::Geometry(v) => {
                JsonValue::String(format!("base64:{}", jsonb::base64_encode(v)))
            }
            CellValue::Year(v) => JsonValue::Int(*v as i64),
            CellValue::Bit { value, .. } => JsonValue::UInt(*value),
            CellValue::Enum { index, value } => match value {
                Some(v) => JsonValue::String(v.clone()),
                None => JsonValue::Int(*index as i64),
            },
            CellValue::Set { bits, values } => match values {
                Some(v) => JsonValue::String(v.join(",")),
                None => JsonValue::UInt(*bits),
            },
            CellValue::Json(v) => v.clone(),
            CellValue::JsonDiff(diffs) => {
                JsonValue::Array(diffs.iter().map(|d| d.to_json()).collect())
            }
            CellValue::Vector(v) => {
                JsonValue::Array(v.iter().map(|x| JsonValue::Float(*x as f64)).collect())
            }
            CellValue::Date { .. }
            | CellValue::Time { .. }
            | CellValue::DateTime { .. }
            | CellValue::Timestamp { .. } => JsonValue::String(self.to_string()),
        }
    }
}

impl fmt::Display for CellValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CellValue::Null => f.write_str("NULL"),
            CellValue::Int(v) => write!(f, "{}", v),
            CellValue::UInt(v) => write!(f, "{}", v),
            CellValue::Float(v) => write!(f, "{}", v),
            CellValue::Double(v) => write!(f, "{}", v),
            CellValue::Decimal(v) | CellValue::String(v) => f.write_str(v),
            CellValue::Bytes(v) | CellValue::Geometry(v) => {
                f.write_str("0x")?;
                for b in v {
                    write!(f, "{:02X}", b)?;
                }
                Ok(())
            }
            CellValue::Year(v) => write!(f, "{:04}", v),
            CellValue::Date { year, month, day } => {
                write!(f, "{:04}-{:02}-{:02}", year, month, day)
            }
            CellValue::Time {
                negative,
                hours,
                minutes,
                seconds,
                micros,
                fsp,
            } => {
                if *negative {
                    f.write_str("-")?;
                }
                write!(f, "{:02}:{:02}:{:02}", hours, minutes, seconds)?;
                write_frac(f, *micros, *fsp)
            }
            CellValue::DateTime {
                year,
                month,
                day,
                hour,
                minute,
                second,
                micros,
                fsp,
            } => {
                write!(
                    f,
                    "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
                    year, month, day, hour, minute, second
                )?;
                write_frac(f, *micros, *fsp)
            }
            CellValue::Timestamp {
                seconds,
                micros,
                fsp,
            } => {
                let (y, mo, d, h, mi, s) = epoch_to_civil(*seconds);
                write!(f, "{:04}-{:02}-{:02} {:02}:{:02}:{:02}", y, mo, d, h, mi, s)?;
                write_frac(f, *micros, *fsp)
            }
            CellValue::Bit { value, bits } => {
                write!(f, "b'{:0width$b}'", value, width = *bits as usize)
            }
            CellValue::Enum { index, value } => match value {
                Some(v) => f.write_str(v),
                None => write!(f, "{}", index),
            },
            CellValue::Set { bits, values } => match values {
                Some(v) => f.write_str(&v.join(",")),
                None => write!(f, "{}", bits),
            },
            CellValue::Json(v) => write!(f, "{}", v),
            CellValue::JsonDiff(d) => {
                let arr = JsonValue::Array(d.iter().map(|x| x.to_json()).collect());
                write!(f, "{}", arr)
            }
            CellValue::Vector(v) => write!(f, "{:?}", v),
        }
    }
}

fn write_frac(f: &mut fmt::Formatter<'_>, micros: u32, fsp: u8) -> fmt::Result {
    if fsp == 0 {
        return Ok(());
    }
    let digits = format!("{:06}", micros);
    write!(f, ".{}", &digits[..(fsp.min(6) as usize)])
}

/// epoch 초 → (년, 월, 일, 시, 분, 초) UTC. (Howard Hinnant 의 civil_from_days)
pub fn epoch_to_civil(secs: i64) -> (i64, u32, u32, u32, u32, u32) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    (
        y,
        m,
        d,
        (rem / 3600) as u32,
        ((rem % 3600) / 60) as u32,
        (rem % 60) as u32,
    )
}

// ---- TIME2 / DATETIME2 packed 표현 (MySQL my_time.cc 와 동일) ----

const TIMEF_INT_OFS: i64 = 0x80_0000;
const TIMEF_OFS: i64 = 0x8000_0000_0000;
const DATETIMEF_INT_OFS: i64 = 0x80_0000_0000;

fn packed_make(int_part: i64, frac: i64) -> i64 {
    int_part.wrapping_shl(24).wrapping_add(frac)
}

fn read_time2_packed(r: &mut Reader, fsp: u8) -> Result<i64> {
    Ok(match fsp {
        1 | 2 => {
            let mut int_part = r.uint_be(3)? as i64 - TIMEF_INT_OFS;
            let mut frac = r.u8()? as i64;
            if int_part < 0 && frac > 0 {
                int_part += 1;
                frac -= 0x100;
            }
            packed_make(int_part, frac * 10_000)
        }
        3 | 4 => {
            let mut int_part = r.uint_be(3)? as i64 - TIMEF_INT_OFS;
            let mut frac = r.uint_be(2)? as i64;
            if int_part < 0 && frac > 0 {
                int_part += 1;
                frac -= 0x10000;
            }
            packed_make(int_part, frac * 100)
        }
        5 | 6 => r.uint_be(6)? as i64 - TIMEF_OFS,
        _ => packed_make(r.uint_be(3)? as i64 - TIMEF_INT_OFS, 0),
    })
}

/// packed TIME → CellValue::Time
pub fn time_from_packed(mut packed: i64, fsp: u8) -> CellValue {
    let negative = packed < 0;
    if negative {
        packed = -packed;
    }
    let hms = packed >> 24;
    let micros = (packed % (1 << 24)) as u32;
    CellValue::Time {
        negative,
        hours: ((hms >> 12) % (1 << 10)) as u32,
        minutes: ((hms >> 6) % (1 << 6)) as u8,
        seconds: (hms % (1 << 6)) as u8,
        micros,
        fsp,
    }
}

/// packed DATETIME → CellValue::DateTime
pub fn datetime_from_packed(mut packed: i64, fsp: u8) -> CellValue {
    if packed < 0 {
        packed = -packed;
    }
    let micros = (packed % (1 << 24)) as u32;
    let ymdhms = packed >> 24;
    let ymd = ymdhms >> 17;
    let ym = ymd >> 5;
    let hms = ymdhms % (1 << 17);
    CellValue::DateTime {
        year: (ym / 13) as u16,
        month: (ym % 13) as u8,
        day: (ymd % (1 << 5)) as u8,
        hour: (hms >> 12) as u8,
        minute: ((hms >> 6) % (1 << 6)) as u8,
        second: (hms % (1 << 6)) as u8,
        micros,
        fsp,
    }
}

/// 소수초 바이트 읽기 (fsp 에 따라 0~3 바이트, big-endian) → 마이크로초
fn read_frac_micros(r: &mut Reader, fsp: u8) -> Result<u32> {
    Ok(match fsp {
        1 | 2 => r.u8()? as u32 * 10_000,
        3 | 4 => r.uint_be(2)? as u32 * 100,
        5 | 6 => r.uint_be(3)? as u32,
        _ => 0,
    })
}

fn meta_u8(meta: &[u8], i: usize) -> u8 {
    meta.get(i).copied().unwrap_or(0)
}

/// latin1 계열 collation 번호
fn is_latin1(collation: u64) -> bool {
    matches!(collation, 5 | 8 | 15 | 31 | 47 | 48 | 49 | 94)
}

fn decode_text(bytes: &[u8], col: &ColumnInfo) -> CellValue {
    match col.collation {
        Some(c) if c == super::constants::BINARY_COLLATION => CellValue::Bytes(bytes.to_vec()),
        Some(c) if is_latin1(c) => CellValue::String(bytes.iter().map(|b| *b as char).collect()),
        _ => match std::str::from_utf8(bytes) {
            Ok(s) => CellValue::String(s.to_string()),
            Err(_) => CellValue::Bytes(bytes.to_vec()),
        },
    }
}

/// 한 컬럼 값 디코딩 (NULL 여부는 호출자가 null 비트맵으로 판단)
pub fn decode_value(r: &mut Reader, col: &ColumnInfo, partial_json: bool) -> Result<CellValue> {
    let meta = &col.meta;
    let unsigned = col.unsigned;

    Ok(match col.real_type {
        ct::TINY => {
            if unsigned {
                CellValue::UInt(r.u8()? as u64)
            } else {
                CellValue::Int(r.i8()? as i64)
            }
        }
        ct::SHORT => {
            if unsigned {
                CellValue::UInt(r.uint_le(2)?)
            } else {
                CellValue::Int(r.int_le(2)?)
            }
        }
        ct::INT24 => {
            if unsigned {
                CellValue::UInt(r.uint_le(3)?)
            } else {
                CellValue::Int(r.int_le(3)?)
            }
        }
        ct::LONG => {
            if unsigned {
                CellValue::UInt(r.uint_le(4)?)
            } else {
                CellValue::Int(r.int_le(4)?)
            }
        }
        ct::LONGLONG => {
            if unsigned {
                CellValue::UInt(r.u64()?)
            } else {
                CellValue::Int(r.i64()?)
            }
        }
        ct::FLOAT => CellValue::Float(r.f32()?),
        ct::DOUBLE => CellValue::Double(r.f64()?),
        ct::NEWDECIMAL => CellValue::Decimal(read_decimal(
            r,
            meta_u8(meta, 0) as usize,
            meta_u8(meta, 1) as usize,
        )?),
        ct::YEAR => {
            let y = r.u8()?;
            CellValue::Year(if y == 0 { 0 } else { 1900 + y as u16 })
        }
        ct::DATE | ct::NEWDATE => {
            let v = r.u24()?;
            CellValue::Date {
                year: (v >> 9) as u16,
                month: ((v >> 5) & 15) as u8,
                day: (v & 31) as u8,
            }
        }
        ct::TIME => {
            // 구형 TIME: HHMMSS 정수 (부호 있는 3바이트)
            let v = r.int_le(3)?;
            let negative = v < 0;
            let v = v.abs();
            CellValue::Time {
                negative,
                hours: (v / 10_000) as u32,
                minutes: ((v % 10_000) / 100) as u8,
                seconds: (v % 100) as u8,
                micros: 0,
                fsp: 0,
            }
        }
        ct::TIME2 => {
            let fsp = meta_u8(meta, 0);
            time_from_packed(read_time2_packed(r, fsp)?, fsp)
        }
        ct::DATETIME => {
            // 구형 DATETIME: YYYYMMDDHHMMSS 정수
            let v = r.u64()?;
            let d = v / 1_000_000;
            let t = v % 1_000_000;
            CellValue::DateTime {
                year: (d / 10_000) as u16,
                month: ((d % 10_000) / 100) as u8,
                day: (d % 100) as u8,
                hour: (t / 10_000) as u8,
                minute: ((t % 10_000) / 100) as u8,
                second: (t % 100) as u8,
                micros: 0,
                fsp: 0,
            }
        }
        ct::DATETIME2 => {
            let fsp = meta_u8(meta, 0);
            let int_part = r.uint_be(5)? as i64 - DATETIMEF_INT_OFS;
            let frac = read_frac_micros(r, fsp)? as i64;
            datetime_from_packed(packed_make(int_part, frac), fsp)
        }
        ct::TIMESTAMP => CellValue::Timestamp {
            seconds: r.u32()? as i64,
            micros: 0,
            fsp: 0,
        },
        ct::TIMESTAMP2 => {
            let fsp = meta_u8(meta, 0);
            let seconds = r.uint_be(4)? as i64;
            let micros = read_frac_micros(r, fsp)?;
            CellValue::Timestamp {
                seconds,
                micros,
                fsp,
            }
        }
        ct::BIT => {
            let nbits = meta_u8(meta, 1) as usize * 8 + meta_u8(meta, 0) as usize;
            let nbytes = nbits.div_ceil(8);
            CellValue::Bit {
                value: r.uint_be(nbytes.min(8))?,
                bits: nbits as u16,
            }
        }
        ct::ENUM => {
            let index = match meta_u8(meta, 1) {
                1 => r.u8()? as u16,
                2 => r.u16()?,
                n => return Err(CdcError::parse(format!("invalid ENUM pack length {}", n))),
            };
            let value = col.enum_values.as_ref().map(|names| {
                if index == 0 {
                    String::new()
                } else {
                    names.get(index as usize - 1).cloned().unwrap_or_default()
                }
            });
            CellValue::Enum { index, value }
        }
        ct::SET => {
            let n = meta_u8(meta, 1) as usize;
            let bits = r.uint_le(n.min(8))?;
            let values = col.set_values.as_ref().map(|names| {
                names
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| *i < 64 && bits & (1 << i) != 0)
                    .map(|(_, n)| n.clone())
                    .collect()
            });
            CellValue::Set { bits, values }
        }
        ct::VARCHAR | ct::VAR_STRING => {
            let max_len = u16::from_le_bytes([meta_u8(meta, 0), meta_u8(meta, 1)]) as usize;
            let len = if max_len < 256 {
                r.u8()? as usize
            } else {
                r.u16()? as usize
            };
            decode_text(r.take(len)?, col)
        }
        ct::STRING => {
            let len = if col.max_length < 256 {
                r.u8()? as usize
            } else {
                r.u16()? as usize
            };
            decode_text(r.take(len)?, col)
        }
        ct::TINY_BLOB | ct::MEDIUM_BLOB | ct::LONG_BLOB | ct::BLOB => {
            let len = r.uint_le(blob_len_size(meta)?)? as usize;
            let bytes = r.take(len)?;
            match col.collation {
                // 문자셋이 있는 BLOB 은 TEXT
                Some(c) if c != super::constants::BINARY_COLLATION => decode_text(bytes, col),
                _ if col.is_text == Some(true) => decode_text(bytes, col),
                _ => CellValue::Bytes(bytes.to_vec()),
            }
        }
        ct::GEOMETRY => {
            let len = r.uint_le(blob_len_size(meta)?)? as usize;
            CellValue::Geometry(r.take(len)?.to_vec())
        }
        ct::VECTOR => {
            let len = r.uint_le(blob_len_size(meta)?)? as usize;
            let bytes = r.take(len)?;
            CellValue::Vector(
                bytes
                    .as_chunks::<4>()
                    .0
                    .iter()
                    .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
                    .collect(),
            )
        }
        ct::JSON => {
            let len = r.uint_le(blob_len_size(meta)?)? as usize;
            let bytes = r.take(len)?;
            if partial_json {
                CellValue::JsonDiff(jsonb::parse_diffs(bytes)?)
            } else {
                CellValue::Json(jsonb::decode(bytes)?)
            }
        }
        other => {
            return Err(CdcError::Unsupported(format!(
                "column type {} ({}) 디코딩은 지원하지 않습니다",
                other,
                ct::name(other)
            )))
        }
    })
}

fn blob_len_size(meta: &[u8]) -> Result<usize> {
    match meta_u8(meta, 0) {
        n @ 1..=4 => Ok(n as usize),
        n => Err(CdcError::parse(format!("invalid BLOB length size {}", n))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(real_type: u8, meta: &[u8]) -> ColumnInfo {
        ColumnInfo::new(0, real_type, meta.to_vec())
    }

    fn decode(c: &ColumnInfo, data: &[u8]) -> CellValue {
        let mut r = Reader::new(data);
        let v = decode_value(&mut r, c, false).unwrap();
        assert!(r.is_empty(), "leftover bytes for {:?}", c.real_type);
        v
    }

    #[test]
    fn integers() {
        assert_eq!(decode(&col(ct::TINY, &[]), &[0xff]), CellValue::Int(-1));
        let mut u = col(ct::TINY, &[]);
        u.unsigned = true;
        assert_eq!(decode(&u, &[0xff]), CellValue::UInt(255));
        assert_eq!(
            decode(&col(ct::INT24, &[]), &[0xff, 0xff, 0xff]),
            CellValue::Int(-1)
        );
        assert_eq!(
            decode(&col(ct::LONGLONG, &[]), &(-5i64).to_le_bytes()),
            CellValue::Int(-5)
        );
    }

    #[test]
    fn datetime2_and_timestamp2() {
        // 2024-11-13 10:30:00 (fsp 0)
        let ym = 2024 * 13 + 11;
        let ymd = (ym << 5) | 13;
        let hms = (10 << 12) | (30 << 6);
        let int_part: i64 = (ymd << 17) | hms;
        let raw = (int_part + DATETIMEF_INT_OFS) as u64;
        let bytes = &raw.to_be_bytes()[3..];
        let v = decode(&col(ct::DATETIME2, &[0]), bytes);
        assert_eq!(v.to_string(), "2024-11-13 10:30:00");

        // fsp 3: .123
        let mut b = bytes.to_vec();
        b.extend_from_slice(&1230u16.to_be_bytes());
        let v = decode(&col(ct::DATETIME2, &[3]), &b);
        assert_eq!(v.to_string(), "2024-11-13 10:30:00.123");

        // TIMESTAMP2 1700000000 = 2023-11-14 22:13:20 UTC
        let v = decode(&col(ct::TIMESTAMP2, &[0]), &1_700_000_000u32.to_be_bytes());
        assert_eq!(v.to_string(), "2023-11-14 22:13:20");
    }

    #[test]
    fn time2() {
        // 12:34:56
        let hms: i64 = (12 << 12) | (34 << 6) | 56;
        let raw = (hms + TIMEF_INT_OFS) as u32;
        let v = decode(&col(ct::TIME2, &[0]), &raw.to_be_bytes()[1..]);
        assert_eq!(v.to_string(), "12:34:56");

        // -01:00:00.5 (fsp 1): MySQL 인코딩 = packed 값 그대로 6바이트(fsp 5,6) 로 확인
        let packed = -(((1i64 << 12) << 24) + 500_000);
        let raw = (packed + TIMEF_OFS) as u64;
        let v = decode(&col(ct::TIME2, &[6]), &raw.to_be_bytes()[2..]);
        assert_eq!(v.to_string(), "-01:00:00.500000");
    }

    #[test]
    fn strings_and_blobs() {
        let mut c = col(ct::VARCHAR, &[0x10, 0x00]);
        assert_eq!(decode(&c, b"\x03abc"), CellValue::String("abc".into()));
        c.collation = Some(63);
        assert_eq!(decode(&c, b"\x03abc"), CellValue::Bytes(b"abc".to_vec()));

        let blob = col(ct::BLOB, &[2]);
        assert_eq!(
            decode(&blob, b"\x02\x00hi"),
            CellValue::Bytes(b"hi".to_vec())
        );

        // CHAR(10) utf8mb4 → max_length 40
        let mut s = ColumnInfo::new(0, ct::STRING, vec![0xfe, 40]);
        s.collation = Some(255);
        assert_eq!(decode(&s, b"\x02ok"), CellValue::String("ok".into()));
    }

    #[test]
    fn enum_set_bit_year_date() {
        let mut e = ColumnInfo::new(0, ct::STRING, vec![0xf7, 1]);
        assert_eq!(e.real_type, ct::ENUM);
        assert_eq!(
            decode(&e, &[2]),
            CellValue::Enum {
                index: 2,
                value: None
            }
        );
        e.enum_values = Some(vec!["a".into(), "b".into()]);
        assert_eq!(decode(&e, &[2]).to_string(), "b");

        let mut s = ColumnInfo::new(0, ct::STRING, vec![0xf8, 1]);
        s.set_values = Some(vec!["x".into(), "y".into(), "z".into()]);
        assert_eq!(decode(&s, &[0b101]).to_string(), "x,z");

        assert_eq!(
            decode(&col(ct::BIT, &[4, 1]), &[0x01, 0x23]),
            CellValue::Bit {
                value: 0x123,
                bits: 12
            }
        );
        assert_eq!(decode(&col(ct::YEAR, &[]), &[124]), CellValue::Year(2024));

        let d: u32 = (2024 << 9) | (2 << 5) | 29;
        assert_eq!(
            decode(&col(ct::NEWDATE, &[]), &d.to_le_bytes()[..3]).to_string(),
            "2024-02-29"
        );
    }

    #[test]
    fn civil() {
        assert_eq!(epoch_to_civil(0), (1970, 1, 1, 0, 0, 0));
        assert_eq!(epoch_to_civil(951_782_400), (2000, 2, 29, 0, 0, 0));
        assert_eq!(epoch_to_civil(-1), (1969, 12, 31, 23, 59, 59));
    }
}
