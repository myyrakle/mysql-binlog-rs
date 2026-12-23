//! 바이트 버퍼 읽기/쓰기 유틸리티
//!
//! MySQL 프로토콜은 대부분 little-endian 이지만 binlog 의 시간/DECIMAL 값은 big-endian 이므로
//! 두 방식을 모두 지원한다.

use crate::error::{CdcError, Result};

/// 슬라이스 위를 움직이는 읽기 커서
#[derive(Debug, Clone)]
pub struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Reader { data, pos: 0 }
    }

    pub fn position(&self) -> usize {
        self.pos
    }

    pub fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    /// 남은 바이트 전체
    pub fn rest(&self) -> &'a [u8] {
        &self.data[self.pos..]
    }

    pub fn peek_u8(&self) -> Option<u8> {
        self.data.get(self.pos).copied()
    }

    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.remaining() < n {
            return Err(CdcError::parse(format!(
                "unexpected end of buffer: need {} bytes at offset {}, have {}",
                n,
                self.pos,
                self.remaining()
            )));
        }
        let s = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    pub fn take_rest(&mut self) -> &'a [u8] {
        let s = &self.data[self.pos..];
        self.pos = self.data.len();
        s
    }

    pub fn skip(&mut self, n: usize) -> Result<()> {
        self.take(n).map(|_| ())
    }

    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub fn i8(&mut self) -> Result<i8> {
        Ok(self.u8()? as i8)
    }

    /// n 바이트(최대 8) little-endian 부호 없는 정수
    pub fn uint_le(&mut self, n: usize) -> Result<u64> {
        debug_assert!(n <= 8);
        let b = self.take(n)?;
        let mut v = 0u64;
        for (i, x) in b.iter().enumerate() {
            v |= (*x as u64) << (8 * i);
        }
        Ok(v)
    }

    /// n 바이트(최대 8) big-endian 부호 없는 정수
    pub fn uint_be(&mut self, n: usize) -> Result<u64> {
        debug_assert!(n <= 8);
        let b = self.take(n)?;
        let mut v = 0u64;
        for x in b {
            v = (v << 8) | *x as u64;
        }
        Ok(v)
    }

    /// n 바이트 little-endian 부호 있는 정수 (부호 확장)
    pub fn int_le(&mut self, n: usize) -> Result<i64> {
        let v = self.uint_le(n)?;
        Ok(sign_extend(v, n))
    }

    /// n 바이트 big-endian 부호 있는 정수 (부호 확장)
    pub fn int_be(&mut self, n: usize) -> Result<i64> {
        let v = self.uint_be(n)?;
        Ok(sign_extend(v, n))
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(self.uint_le(2)? as u16)
    }

    pub fn u24(&mut self) -> Result<u32> {
        Ok(self.uint_le(3)? as u32)
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(self.uint_le(4)? as u32)
    }

    pub fn u48(&mut self) -> Result<u64> {
        self.uint_le(6)
    }

    pub fn u64(&mut self) -> Result<u64> {
        self.uint_le(8)
    }

    pub fn i64(&mut self) -> Result<i64> {
        Ok(self.u64()? as i64)
    }

    pub fn f32(&mut self) -> Result<f32> {
        Ok(f32::from_bits(self.u32()?))
    }

    pub fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.u64()?))
    }

    /// Length-encoded integer. `0xfb`(NULL) 이면 `None`.
    pub fn lenenc_int_opt(&mut self) -> Result<Option<u64>> {
        let first = self.u8()?;
        match first {
            0..=0xfa => Ok(Some(first as u64)),
            0xfb => Ok(None),
            0xfc => Ok(Some(self.uint_le(2)?)),
            0xfd => Ok(Some(self.uint_le(3)?)),
            0xfe => Ok(Some(self.uint_le(8)?)),
            0xff => Err(CdcError::parse(
                "invalid length-encoded integer prefix 0xff",
            )),
        }
    }

    pub fn lenenc_int(&mut self) -> Result<u64> {
        self.lenenc_int_opt()?
            .ok_or_else(|| CdcError::parse("unexpected NULL length-encoded integer"))
    }

    /// Length-encoded string. NULL(`0xfb`) 이면 `None`.
    pub fn lenenc_bytes_opt(&mut self) -> Result<Option<&'a [u8]>> {
        match self.lenenc_int_opt()? {
            Some(n) => Ok(Some(self.take(n as usize)?)),
            None => Ok(None),
        }
    }

    pub fn lenenc_bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.lenenc_int()? as usize;
        self.take(n)
    }

    pub fn lenenc_string(&mut self) -> Result<String> {
        Ok(String::from_utf8_lossy(self.lenenc_bytes()?).into_owned())
    }

    /// NUL 로 끝나는 바이트열 (NUL 은 소비하되 반환값에서 제외). NUL 이 없으면 끝까지.
    pub fn null_terminated(&mut self) -> &'a [u8] {
        let rest = self.rest();
        match rest.iter().position(|b| *b == 0) {
            Some(i) => {
                self.pos += i + 1;
                &rest[..i]
            }
            None => {
                self.pos = self.data.len();
                rest
            }
        }
    }

    pub fn null_terminated_string(&mut self) -> String {
        String::from_utf8_lossy(self.null_terminated()).into_owned()
    }
}

fn sign_extend(v: u64, n: usize) -> i64 {
    if n == 0 || n >= 8 {
        return v as i64;
    }
    let shift = 64 - 8 * n as u32;
    ((v << shift) as i64) >> shift
}

/// 쓰기용 헬퍼 (Vec<u8> 확장)
pub trait WriteExt {
    fn put_u8(&mut self, v: u8);
    fn put_u16(&mut self, v: u16);
    fn put_u24(&mut self, v: u32);
    fn put_u32(&mut self, v: u32);
    fn put_u64(&mut self, v: u64);
    fn put_lenenc_int(&mut self, v: u64);
    fn put_lenenc_bytes(&mut self, v: &[u8]);
    fn put_null_terminated(&mut self, v: &[u8]);
}

impl WriteExt for Vec<u8> {
    fn put_u8(&mut self, v: u8) {
        self.push(v);
    }

    fn put_u16(&mut self, v: u16) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_u24(&mut self, v: u32) {
        self.extend_from_slice(&v.to_le_bytes()[..3]);
    }

    fn put_u32(&mut self, v: u32) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_u64(&mut self, v: u64) {
        self.extend_from_slice(&v.to_le_bytes());
    }

    fn put_lenenc_int(&mut self, v: u64) {
        if v < 0xfb {
            self.push(v as u8);
        } else if v < 1 << 16 {
            self.push(0xfc);
            self.put_u16(v as u16);
        } else if v < 1 << 24 {
            self.push(0xfd);
            self.put_u24(v as u32);
        } else {
            self.push(0xfe);
            self.put_u64(v);
        }
    }

    fn put_lenenc_bytes(&mut self, v: &[u8]) {
        self.put_lenenc_int(v.len() as u64);
        self.extend_from_slice(v);
    }

    fn put_null_terminated(&mut self, v: &[u8]) {
        self.extend_from_slice(v);
        self.push(0);
    }
}

/// 비트맵의 i 번째 비트 (LSB 우선, MySQL row 이미지 비트맵 방식)
pub fn bit_set(bitmap: &[u8], i: usize) -> bool {
    bitmap
        .get(i / 8)
        .map(|b| b & (1 << (i % 8)) != 0)
        .unwrap_or(false)
}

/// 비트맵의 i 번째 비트 (MSB 우선, TABLE_MAP optional metadata 방식)
pub fn bit_set_msb(bitmap: &[u8], i: usize) -> bool {
    bitmap
        .get(i / 8)
        .map(|b| b & (0x80 >> (i % 8)) != 0)
        .unwrap_or(false)
}

/// 비트맵에서 켜진 비트 수
pub fn count_bits(bitmap: &[u8], nbits: usize) -> usize {
    (0..nbits).filter(|i| bit_set(bitmap, *i)).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lenenc_roundtrip() {
        for v in [
            0u64,
            250,
            251,
            0xffff,
            0x10000,
            0xffffff,
            0x1000000,
            u64::MAX,
        ] {
            let mut buf = Vec::new();
            buf.put_lenenc_int(v);
            assert_eq!(Reader::new(&buf).lenenc_int().unwrap(), v);
        }
        assert_eq!(Reader::new(&[0xfb]).lenenc_int_opt().unwrap(), None);
    }

    #[test]
    fn signed_reads() {
        assert_eq!(Reader::new(&[0xff, 0xff, 0xff]).int_le(3).unwrap(), -1);
        assert_eq!(Reader::new(&[0x80, 0x00]).int_be(2).unwrap(), -32768);
        assert_eq!(Reader::new(&[0x01, 0x02]).uint_be(2).unwrap(), 0x0102);
    }

    #[test]
    fn null_terminated_reads() {
        let mut r = Reader::new(b"abc\0def");
        assert_eq!(r.null_terminated(), b"abc");
        assert_eq!(r.null_terminated(), b"def");
        assert!(r.is_empty());
    }

    #[test]
    fn bitmaps() {
        assert!(bit_set(&[0b0000_0010], 1));
        assert!(!bit_set(&[0b0000_0010], 0));
        assert!(bit_set_msb(&[0b0100_0000], 1));
        assert_eq!(count_bits(&[0xff, 0x01], 9), 9);
    }
}
