//! MySQL 바이너리 JSON (JSONB) 디코딩
//!
//! 형식 (sql-common/json_binary.cc):
//! ```text
//! doc   := type value
//! type  := 0x00 small object | 0x01 large object | 0x02 small array | 0x03 large array
//!        | 0x04 literal | 0x05 int16 | 0x06 uint16 | 0x07 int32 | 0x08 uint32
//!        | 0x09 int64 | 0x0a uint64 | 0x0b double | 0x0c string | 0x0f opaque
//! object := count size key-entry* value-entry* key* value*
//! array  := count size value-entry* value*
//! ```
//! small 은 count/size/offset 이 2바이트, large 는 4바이트. 오프셋은 객체/배열 시작 기준.
//! literal, int16, uint16 (large 에서는 int32, uint32 도) 은 value-entry 안에 inline 으로 저장된다.

use super::constants::column_type as ct;
use super::decimal::read_decimal;
use super::value::{datetime_from_packed, time_from_packed};
use crate::buf::Reader;
use crate::error::{CdcError, Result};
use crate::json::JsonValue;

const SMALL_OBJECT: u8 = 0x00;
const LARGE_OBJECT: u8 = 0x01;
const SMALL_ARRAY: u8 = 0x02;
const LARGE_ARRAY: u8 = 0x03;
const LITERAL: u8 = 0x04;
const INT16: u8 = 0x05;
const UINT16: u8 = 0x06;
const INT32: u8 = 0x07;
const UINT32: u8 = 0x08;
const INT64: u8 = 0x09;
const UINT64: u8 = 0x0a;
const DOUBLE: u8 = 0x0b;
const STRING: u8 = 0x0c;
const OPAQUE: u8 = 0x0f;

const LITERAL_NULL: u8 = 0x00;
const LITERAL_TRUE: u8 = 0x01;
const LITERAL_FALSE: u8 = 0x02;

/// 최대 중첩 깊이 (MySQL 과 동일하게 100)
const MAX_DEPTH: usize = 100;

/// JSONB 문서 전체 디코딩. 길이 0 은 JSON null 로 취급한다.
pub fn decode(data: &[u8]) -> Result<JsonValue> {
    if data.is_empty() {
        return Ok(JsonValue::Null);
    }
    decode_value(data[0], &data[1..], 0)
}

fn err(msg: &str) -> CdcError {
    CdcError::parse(format!("invalid JSONB: {}", msg))
}

fn decode_value(t: u8, data: &[u8], depth: usize) -> Result<JsonValue> {
    if depth > MAX_DEPTH {
        return Err(err("document too deeply nested"));
    }
    let mut r = Reader::new(data);
    match t {
        SMALL_OBJECT => decode_container(data, false, true, depth),
        LARGE_OBJECT => decode_container(data, true, true, depth),
        SMALL_ARRAY => decode_container(data, false, false, depth),
        LARGE_ARRAY => decode_container(data, true, false, depth),
        LITERAL => decode_literal(r.u8()?),
        INT16 => Ok(JsonValue::Int(r.int_le(2)?)),
        UINT16 => Ok(JsonValue::UInt(r.uint_le(2)?)),
        INT32 => Ok(JsonValue::Int(r.int_le(4)?)),
        UINT32 => Ok(JsonValue::UInt(r.uint_le(4)?)),
        INT64 => Ok(JsonValue::Int(r.i64()?)),
        UINT64 => Ok(JsonValue::UInt(r.u64()?)),
        DOUBLE => Ok(JsonValue::Float(r.f64()?)),
        STRING => {
            let len = read_variable_length(&mut r)?;
            Ok(JsonValue::String(
                String::from_utf8_lossy(r.take(len)?).into_owned(),
            ))
        }
        OPAQUE => {
            let field_type = r.u8()?;
            let len = read_variable_length(&mut r)?;
            decode_opaque(field_type, r.take(len)?)
        }
        other => Err(err(&format!("unknown value type 0x{:02x}", other))),
    }
}

fn decode_literal(v: u8) -> Result<JsonValue> {
    match v {
        LITERAL_NULL => Ok(JsonValue::Null),
        LITERAL_TRUE => Ok(JsonValue::Bool(true)),
        LITERAL_FALSE => Ok(JsonValue::Bool(false)),
        _ => Err(err("unknown literal")),
    }
}

/// 가변 길이 정수: 각 바이트 하위 7비트, 최상위 비트가 1이면 계속
fn read_variable_length(r: &mut Reader) -> Result<usize> {
    let mut len = 0usize;
    for i in 0..5 {
        let b = r.u8()?;
        len |= ((b & 0x7f) as usize) << (7 * i);
        if b & 0x80 == 0 {
            return Ok(len);
        }
    }
    Err(err("variable length too long"))
}

fn decode_container(data: &[u8], large: bool, is_object: bool, depth: usize) -> Result<JsonValue> {
    let off_size = if large { 4 } else { 2 };
    let mut r = Reader::new(data);
    let count = r.uint_le(off_size)? as usize;
    let size = r.uint_le(off_size)? as usize;
    if size > data.len() {
        return Err(err("container size exceeds buffer"));
    }
    let data = &data[..size];

    let key_entry_size = off_size + 2;
    let value_entry_size = 1 + off_size;
    let header = 2 * off_size;
    let keys_start = header;
    let values_start = header + if is_object { count * key_entry_size } else { 0 };

    let mut keys = Vec::with_capacity(if is_object { count } else { 0 });
    if is_object {
        for i in 0..count {
            let mut kr = Reader::new(data);
            kr.skip(keys_start + i * key_entry_size)?;
            let key_offset = kr.uint_le(off_size)? as usize;
            let key_len = kr.u16()? as usize;
            let key = data
                .get(key_offset..key_offset + key_len)
                .ok_or_else(|| err("key out of bounds"))?;
            keys.push(String::from_utf8_lossy(key).into_owned());
        }
    }

    let mut values = Vec::with_capacity(count);
    for i in 0..count {
        let mut vr = Reader::new(data);
        vr.skip(values_start + i * value_entry_size)?;
        let t = vr.u8()?;
        let inline = match t {
            LITERAL | INT16 | UINT16 => true,
            INT32 | UINT32 => large,
            _ => false,
        };
        let v = if inline {
            let raw = vr.take(off_size)?;
            match t {
                LITERAL => decode_literal(raw[0])?,
                INT16 => JsonValue::Int(i16::from_le_bytes([raw[0], raw[1]]) as i64),
                UINT16 => JsonValue::UInt(u16::from_le_bytes([raw[0], raw[1]]) as u64),
                INT32 => {
                    JsonValue::Int(i32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as i64)
                }
                _ => JsonValue::UInt(u32::from_le_bytes([raw[0], raw[1], raw[2], raw[3]]) as u64),
            }
        } else {
            let offset = vr.uint_le(off_size)? as usize;
            let slice = data
                .get(offset..)
                .ok_or_else(|| err("value out of bounds"))?;
            decode_value(t, slice, depth + 1)?
        };
        values.push(v);
    }

    if is_object {
        Ok(JsonValue::Object(keys.into_iter().zip(values).collect()))
    } else {
        Ok(JsonValue::Array(values))
    }
}

/// opaque 값: MySQL 컬럼 타입 + 원시 바이트 (DECIMAL, 날짜/시간 등)
fn decode_opaque(field_type: u8, data: &[u8]) -> Result<JsonValue> {
    match field_type {
        ct::NEWDECIMAL => {
            let mut r = Reader::new(data);
            let precision = r.u8()? as usize;
            let scale = r.u8()? as usize;
            Ok(JsonValue::Number(read_decimal(&mut r, precision, scale)?))
        }
        ct::DATE | ct::DATETIME | ct::TIMESTAMP | ct::NEWDATE | ct::DATETIME2 | ct::TIMESTAMP2 => {
            let packed = Reader::new(data).i64()?;
            let v = datetime_from_packed(packed, 6);
            let s = v.to_string();
            Ok(JsonValue::String(match field_type {
                ct::DATE | ct::NEWDATE => s[..10].to_string(),
                _ => trim_zero_micros(s),
            }))
        }
        ct::TIME | ct::TIME2 => {
            let packed = Reader::new(data).i64()?;
            Ok(JsonValue::String(trim_zero_micros(
                time_from_packed(packed, 6).to_string(),
            )))
        }
        _ => Ok(JsonValue::String(format!(
            "base64:type{}:{}",
            field_type,
            base64_encode(data)
        ))),
    }
}

fn trim_zero_micros(s: String) -> String {
    match s.strip_suffix(".000000") {
        Some(t) => t.to_string(),
        None => s,
    }
}

pub fn base64_encode(data: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// 부분 JSON 업데이트 연산
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonDiffOp {
    Replace,
    Insert,
    Remove,
}

/// 부분 JSON 업데이트 (`JSON_SET`/`JSON_REPLACE`/`JSON_REMOVE` 의 binlog 표현)
#[derive(Debug, Clone, PartialEq)]
pub struct JsonDiff {
    pub op: JsonDiffOp,
    pub path: String,
    pub value: Option<JsonValue>,
}

impl JsonDiff {
    pub fn to_json(&self) -> JsonValue {
        let op = match self.op {
            JsonDiffOp::Replace => "REPLACE",
            JsonDiffOp::Insert => "INSERT",
            JsonDiffOp::Remove => "REMOVE",
        };
        let mut fields = vec![
            ("op".to_string(), JsonValue::String(op.to_string())),
            ("path".to_string(), JsonValue::String(self.path.clone())),
        ];
        if let Some(v) = &self.value {
            fields.push(("value".to_string(), v.clone()));
        }
        JsonValue::Object(fields)
    }
}

/// 부분 업데이트 목록: op(u8) path(lenenc str) [value(lenenc jsonb)] ...
pub fn parse_diffs(data: &[u8]) -> Result<Vec<JsonDiff>> {
    let mut r = Reader::new(data);
    let mut diffs = Vec::new();
    while !r.is_empty() {
        let op = match r.u8()? {
            0 => JsonDiffOp::Replace,
            1 => JsonDiffOp::Insert,
            2 => JsonDiffOp::Remove,
            o => return Err(err(&format!("unknown JSON diff operation {}", o))),
        };
        let path = r.lenenc_string()?;
        let value = if op != JsonDiffOp::Remove {
            Some(decode(r.lenenc_bytes()?)?)
        } else {
            None
        };
        diffs.push(JsonDiff { op, path, value });
    }
    Ok(diffs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scalar_values() {
        assert_eq!(
            decode(&[LITERAL, LITERAL_TRUE]).unwrap(),
            JsonValue::Bool(true)
        );
        assert_eq!(decode(&[INT16, 0xff, 0xff]).unwrap(), JsonValue::Int(-1));
        assert_eq!(
            decode(&[STRING, 3, b'a', b'b', b'c']).unwrap(),
            JsonValue::String("abc".into())
        );
        assert_eq!(decode(&[]).unwrap(), JsonValue::Null);
    }

    #[test]
    fn small_object_with_nested_array() {
        // {"a": 1, "b": [true, "x"]}
        // object: count=2 size=? key entries(2*4) value entries(2*3)
        let mut arr = Vec::new();
        // array: count=2, size, entries (2*3), then string
        arr.extend_from_slice(&2u16.to_le_bytes());
        let arr_size = 4 + 2 * 3 + 2;
        arr.extend_from_slice(&(arr_size as u16).to_le_bytes());
        arr.extend_from_slice(&[LITERAL, LITERAL_TRUE, 0]);
        arr.extend_from_slice(&[STRING]);
        arr.extend_from_slice(&((4 + 2 * 3) as u16).to_le_bytes());
        arr.extend_from_slice(&[1, b'x']);

        let header = 4 + 2 * 4 + 2 * 3;
        let key_a = header;
        let key_b = header + 1;
        let arr_off = header + 2;
        let size = arr_off + arr.len();

        let mut obj = vec![SMALL_OBJECT];
        obj.extend_from_slice(&2u16.to_le_bytes());
        obj.extend_from_slice(&(size as u16).to_le_bytes());
        obj.extend_from_slice(&(key_a as u16).to_le_bytes());
        obj.extend_from_slice(&1u16.to_le_bytes());
        obj.extend_from_slice(&(key_b as u16).to_le_bytes());
        obj.extend_from_slice(&1u16.to_le_bytes());
        obj.extend_from_slice(&[INT16, 1, 0]);
        obj.push(SMALL_ARRAY);
        obj.extend_from_slice(&(arr_off as u16).to_le_bytes());
        obj.extend_from_slice(b"ab");
        obj.extend_from_slice(&arr);

        let v = decode(&obj).unwrap();
        assert_eq!(v.to_json_string(), r#"{"a":1,"b":[true,"x"]}"#);
    }

    #[test]
    fn base64() {
        assert_eq!(base64_encode(b"hello"), "aGVsbG8=");
        assert_eq!(base64_encode(b"hi!"), "aGkh");
    }

    #[test]
    fn diffs() {
        // REPLACE $.a = 5 ; REMOVE $.b
        let mut d = vec![0u8, 3];
        d.extend_from_slice(b"$.a");
        d.extend_from_slice(&[3, INT16, 5, 0]);
        d.extend_from_slice(&[2, 3]);
        d.extend_from_slice(b"$.b");
        let diffs = parse_diffs(&d).unwrap();
        assert_eq!(diffs.len(), 2);
        assert_eq!(diffs[0].value, Some(JsonValue::Int(5)));
        assert_eq!(diffs[1].op, JsonDiffOp::Remove);
    }
}
