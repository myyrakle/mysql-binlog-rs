//! DECIMAL (MYSQL_TYPE_NEWDECIMAL) 바이너리 디코딩
//!
//! MySQL 은 DECIMAL(p, s) 을 9자리 단위 그룹으로 나눠 big-endian 으로 저장한다.
//! - 정수부 앞쪽 남는 자리(intg % 9)와 소수부 뒤쪽 남는 자리(scale % 9)는 필요한 바이트만 사용
//! - 첫 바이트의 최상위 비트를 뒤집어 저장하며, 음수는 모든 바이트를 반전한다.

use crate::buf::Reader;
use crate::error::{CdcError, Result};

const DIG_PER_DEC: usize = 9;
const DIG_TO_BYTES: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];

/// DECIMAL(precision, scale) 의 바이너리 크기
pub fn bin_size(precision: usize, scale: usize) -> usize {
    let intg = precision.saturating_sub(scale);
    (intg / DIG_PER_DEC) * 4
        + DIG_TO_BYTES[intg % DIG_PER_DEC]
        + (scale / DIG_PER_DEC) * 4
        + DIG_TO_BYTES[scale % DIG_PER_DEC]
}

/// 리더에서 DECIMAL 하나를 읽어 10진 문자열로 반환 (정밀도 손실 없음)
pub fn read_decimal(r: &mut Reader, precision: usize, scale: usize) -> Result<String> {
    if scale > precision || precision == 0 {
        return Err(CdcError::parse(format!(
            "invalid DECIMAL({}, {})",
            precision, scale
        )));
    }
    let size = bin_size(precision, scale);
    let mut buf = r.take(size)?.to_vec();
    buf[0] ^= 0x80;
    let negative = buf[0] & 0x80 != 0;
    if negative {
        for b in buf.iter_mut() {
            *b ^= 0xff;
        }
    }

    let intg = precision - scale;
    let mut br = Reader::new(&buf);

    let mut int_part = String::new();
    let lead = intg % DIG_PER_DEC;
    if lead > 0 {
        let v = br.uint_be(DIG_TO_BYTES[lead])?;
        int_part.push_str(&v.to_string());
    }
    for _ in 0..intg / DIG_PER_DEC {
        let v = br.uint_be(4)?;
        int_part.push_str(&format!("{:09}", v));
    }
    let int_part = int_part.trim_start_matches('0');
    let int_part = if int_part.is_empty() { "0" } else { int_part };

    let mut frac_part = String::new();
    for _ in 0..scale / DIG_PER_DEC {
        let v = br.uint_be(4)?;
        frac_part.push_str(&format!("{:09}", v));
    }
    let tail = scale % DIG_PER_DEC;
    if tail > 0 {
        let v = br.uint_be(DIG_TO_BYTES[tail])?;
        frac_part.push_str(&format!("{:0width$}", v, width = tail));
    }

    let is_zero = int_part == "0" && frac_part.bytes().all(|c| c == b'0');
    let mut out = String::with_capacity(int_part.len() + frac_part.len() + 2);
    if negative && !is_zero {
        out.push('-');
    }
    out.push_str(int_part);
    if !frac_part.is_empty() {
        out.push('.');
        out.push_str(&frac_part);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dec(bytes: &[u8], p: usize, s: usize) -> String {
        read_decimal(&mut Reader::new(bytes), p, s).unwrap()
    }

    #[test]
    fn sizes() {
        assert_eq!(bin_size(10, 2), 5);
        assert_eq!(bin_size(14, 4), 7);
        assert_eq!(bin_size(65, 30), 30);
    }

    #[test]
    fn mysql_doc_example() {
        // MySQL 소스 decimal.cc 주석의 예: 1234567890.1234 as DECIMAL(14,4)
        // => 81 0D FB 38 D2 04 D2
        assert_eq!(
            dec(&[0x81, 0x0D, 0xFB, 0x38, 0xD2, 0x04, 0xD2], 14, 4),
            "1234567890.1234"
        );
        // -1234567890.1234 => 7E F2 04 C7 2D FB 2D
        assert_eq!(
            dec(&[0x7E, 0xF2, 0x04, 0xC7, 0x2D, 0xFB, 0x2D], 14, 4),
            "-1234567890.1234"
        );
    }

    #[test]
    fn small_values() {
        // DECIMAL(10,2) 150.00 : intg=8 → 4바이트, frac=2 → 1바이트
        // 정수부 150 = 0x00000096, 첫 비트 반전 → 0x80000096, 소수 00
        assert_eq!(dec(&[0x80, 0x00, 0x00, 0x96, 0x00], 10, 2), "150.00");
        assert_eq!(dec(&[0x80, 0x00, 0x00, 0x00, 0x05], 10, 2), "0.05");
        // -0.05: 양수 인코딩을 모두 반전
        assert_eq!(dec(&[0x7f, 0xff, 0xff, 0xff, 0xfa], 10, 2), "-0.05");
        // 0
        assert_eq!(dec(&[0x80, 0x00, 0x00, 0x00, 0x00], 10, 2), "0.00");
    }
}
