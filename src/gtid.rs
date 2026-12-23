//! GTID (Global Transaction ID) 관리
//!
//! GTID 형식: `UUID:transaction_id`
//! GTID 집합 형식 (MySQL 출력): `uuid1:1-100:200,uuid2:1-50`
//! 구분자로 `uuid:1-100,200` 처럼 쉼표만 쓴 형식도 받아들인다.
//!
//! 바이너리 인코딩 (PREVIOUS_GTIDS 이벤트, COM_BINLOG_DUMP_GTID):
//! ```text
//! n_sids: u64
//! repeat n_sids:
//!   sid: [u8; 16]
//!   n_intervals: u64
//!   repeat n_intervals: start: u64, end_exclusive: u64
//! ```

use crate::buf::{Reader, WriteExt};
use crate::error::{CdcError, Result};
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

/// 서버 UUID (source id)
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub fn is_nil(&self) -> bool {
        self.0 == [0u8; 16]
    }
}

impl fmt::Display for Uuid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let b = &self.0;
        for (i, x) in b.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                f.write_str("-")?;
            }
            write!(f, "{:02x}", x)?;
        }
        Ok(())
    }
}

impl FromStr for Uuid {
    type Err = CdcError;

    fn from_str(s: &str) -> Result<Self> {
        let hex: Vec<u8> = s.bytes().filter(|c| *c != b'-').collect();
        if hex.len() != 32 {
            return Err(CdcError::GtidError(format!("invalid UUID: {}", s)));
        }
        let mut out = [0u8; 16];
        for i in 0..16 {
            let pair = std::str::from_utf8(&hex[i * 2..i * 2 + 2]).unwrap_or("");
            out[i] = u8::from_str_radix(pair, 16)
                .map_err(|_| CdcError::GtidError(format!("invalid UUID: {}", s)))?;
        }
        Ok(Uuid(out))
    }
}

/// 닫힌 구간 [start, end]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct GtidRange {
    pub start: u64,
    pub end: u64,
}

impl GtidRange {
    pub fn new(start: u64, end: u64) -> Result<Self> {
        if start == 0 || start > end {
            return Err(CdcError::GtidError(format!(
                "invalid GTID interval {}-{}",
                start, end
            )));
        }
        Ok(GtidRange { start, end })
    }

    pub fn contains(&self, value: u64) -> bool {
        value >= self.start && value <= self.end
    }
}

/// 단일 GTID
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Gtid {
    pub sid: Uuid,
    pub gno: u64,
}

impl fmt::Display for Gtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.sid, self.gno)
    }
}

impl FromStr for Gtid {
    type Err = CdcError;

    fn from_str(s: &str) -> Result<Self> {
        let (sid, gno) = s
            .trim()
            .rsplit_once(':')
            .ok_or_else(|| CdcError::GtidError(format!("invalid GTID: {}", s)))?;
        if sid.contains(':') {
            return Err(CdcError::Unsupported(format!(
                "tagged GTID 는 지원하지 않습니다: {}",
                s
            )));
        }
        Ok(Gtid {
            sid: sid.parse()?,
            gno: gno
                .parse()
                .map_err(|_| CdcError::GtidError(format!("invalid GTID number: {}", s)))?,
        })
    }
}

/// GTID 집합
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GtidSet {
    /// sid → 정렬·병합된 구간 목록
    sets: BTreeMap<Uuid, Vec<GtidRange>>,
}

impl GtidSet {
    pub fn new() -> Self {
        GtidSet::default()
    }

    /// 문자열 파싱. 빈 문자열/`NULL` 은 빈 집합.
    pub fn parse(s: &str) -> Result<Self> {
        let mut set = GtidSet::new();
        let s = s.trim();
        if s.is_empty() || s.eq_ignore_ascii_case("null") {
            return Ok(set);
        }

        let mut current: Option<Uuid> = None;
        for part in s.split(',') {
            let part = part.trim();
            if part.is_empty() {
                continue;
            }
            let mut tokens = part.split(':').map(str::trim);
            let first = tokens.next().unwrap_or("");

            // "uuid:..." 이면 새 sid, 아니면 직전 sid 의 구간 ("uuid:1-5,7" 형식 호환)
            let intervals: Vec<&str> = if first.len() >= 32 && first.parse::<Uuid>().is_ok() {
                current = Some(first.parse()?);
                tokens.collect()
            } else {
                std::iter::once(first).chain(tokens).collect()
            };

            let sid = current.ok_or_else(|| {
                CdcError::GtidError(format!("GTID set must start with UUID: {}", s))
            })?;

            for iv in intervals {
                if iv.is_empty() {
                    continue;
                }
                if iv.chars().next().is_some_and(|c| c.is_ascii_alphabetic()) {
                    return Err(CdcError::Unsupported(format!(
                        "tagged GTID 는 지원하지 않습니다: {}",
                        part
                    )));
                }
                let range = match iv.split_once('-') {
                    Some((a, b)) => GtidRange::new(parse_gno(a)?, parse_gno(b)?)?,
                    None => {
                        let n = parse_gno(iv)?;
                        GtidRange::new(n, n)?
                    }
                };
                set.add_range(sid, range);
            }
            set.sets.entry(sid).or_default();
        }
        set.sets.retain(|_, v| !v.is_empty());
        Ok(set)
    }

    pub fn add(&mut self, gtid: Gtid) {
        self.add_range(
            gtid.sid,
            GtidRange {
                start: gtid.gno,
                end: gtid.gno,
            },
        );
    }

    /// "uuid:gno" 문자열 GTID 추가
    pub fn add_gtid(&mut self, gtid: &str) -> Result<()> {
        self.add(gtid.parse()?);
        Ok(())
    }

    pub fn add_range(&mut self, sid: Uuid, range: GtidRange) {
        let ranges = self.sets.entry(sid).or_default();
        let idx = ranges.partition_point(|r| r.start < range.start);
        ranges.insert(idx, range);
        // 인접/겹치는 구간 병합
        let mut merged: Vec<GtidRange> = Vec::with_capacity(ranges.len());
        for r in ranges.drain(..) {
            match merged.last_mut() {
                Some(last) if r.start <= last.end.saturating_add(1) => {
                    last.end = last.end.max(r.end);
                }
                _ => merged.push(r),
            }
        }
        *ranges = merged;
    }

    pub fn contains(&self, gtid: &Gtid) -> bool {
        self.sets
            .get(&gtid.sid)
            .map(|ranges| ranges.iter().any(|r| r.contains(gtid.gno)))
            .unwrap_or(false)
    }

    pub fn contains_str(&self, gtid: &str) -> bool {
        gtid.parse::<Gtid>()
            .map(|g| self.contains(&g))
            .unwrap_or(false)
    }

    /// 합집합
    pub fn union(&mut self, other: &GtidSet) {
        for (sid, ranges) in &other.sets {
            for r in ranges {
                self.add_range(*sid, *r);
            }
        }
    }

    /// 차집합 (self - other)
    pub fn subtract(&self, other: &GtidSet) -> GtidSet {
        let mut result = GtidSet::new();
        for (sid, ranges) in &self.sets {
            let mut remaining = ranges.clone();
            if let Some(sub) = other.sets.get(sid) {
                for s in sub {
                    let mut next = Vec::new();
                    for r in remaining {
                        if r.end < s.start || r.start > s.end {
                            next.push(r);
                            continue;
                        }
                        if r.start < s.start {
                            next.push(GtidRange {
                                start: r.start,
                                end: s.start - 1,
                            });
                        }
                        if r.end > s.end {
                            next.push(GtidRange {
                                start: s.end + 1,
                                end: r.end,
                            });
                        }
                    }
                    remaining = next;
                }
            }
            if !remaining.is_empty() {
                result.sets.insert(*sid, remaining);
            }
        }
        result
    }

    /// self ⊆ other
    pub fn is_subset_of(&self, other: &GtidSet) -> bool {
        self.subtract(other).is_empty()
    }

    pub fn is_empty(&self) -> bool {
        self.sets.values().all(|r| r.is_empty())
    }

    pub fn iter(&self) -> impl Iterator<Item = (&Uuid, &[GtidRange])> {
        self.sets.iter().map(|(k, v)| (k, v.as_slice()))
    }

    /// 바이너리 인코딩 (COM_BINLOG_DUMP_GTID 용)
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        let sets: Vec<_> = self.sets.iter().filter(|(_, r)| !r.is_empty()).collect();
        buf.put_u64(sets.len() as u64);
        for (sid, ranges) in sets {
            buf.extend_from_slice(&sid.0);
            buf.put_u64(ranges.len() as u64);
            for r in ranges {
                buf.put_u64(r.start);
                buf.put_u64(r.end + 1);
            }
        }
        buf
    }

    /// 바이너리 디코딩 (PREVIOUS_GTIDS 이벤트)
    pub fn decode(data: &[u8]) -> Result<Self> {
        let mut r = Reader::new(data);
        let mut set = GtidSet::new();
        let n_sids = r.u64()?;
        for _ in 0..n_sids {
            let mut sid = [0u8; 16];
            sid.copy_from_slice(r.take(16)?);
            let n_intervals = r.u64()?;
            for _ in 0..n_intervals {
                let start = r.u64()?;
                let end = r.u64()?;
                if end > start {
                    set.add_range(Uuid(sid), GtidRange::new(start, end - 1)?);
                }
            }
        }
        Ok(set)
    }
}

fn parse_gno(s: &str) -> Result<u64> {
    s.trim()
        .parse::<u64>()
        .map_err(|_| CdcError::GtidError(format!("invalid GTID number: {}", s)))
}

impl fmt::Display for GtidSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut first = true;
        for (sid, ranges) in &self.sets {
            if ranges.is_empty() {
                continue;
            }
            if !first {
                f.write_str(",")?;
            }
            first = false;
            write!(f, "{}", sid)?;
            for r in ranges {
                if r.start == r.end {
                    write!(f, ":{}", r.start)?;
                } else {
                    write!(f, ":{}-{}", r.start, r.end)?;
                }
            }
        }
        Ok(())
    }
}

impl FromStr for GtidSet {
    type Err = CdcError;

    fn from_str(s: &str) -> Result<Self> {
        GtidSet::parse(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const U1: &str = "550e8400-e29b-41d4-a716-446655440000";
    const U2: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";

    #[test]
    fn parse_mysql_format() {
        let s = format!("{}:1-100:200:300-400,\n{}:1-5", U1, U2);
        let set = GtidSet::parse(&s).unwrap();
        // BTreeMap 정렬 순서: U2(3e..) 가 먼저
        assert_eq!(
            set.to_string(),
            format!("{}:1-5,{}:1-100:200:300-400", U2, U1)
        );
    }

    #[test]
    fn parse_comma_format() {
        let set = GtidSet::parse(&format!("{}:1-100,200,300-400", U1)).unwrap();
        assert_eq!(set.to_string(), format!("{}:1-100:200:300-400", U1));
    }

    #[test]
    fn add_merges_adjacent() {
        let mut set = GtidSet::new();
        for n in [3, 1, 2, 5] {
            set.add_gtid(&format!("{}:{}", U1, n)).unwrap();
        }
        assert_eq!(set.to_string(), format!("{}:1-3:5", U1));
        set.add_gtid(&format!("{}:4", U1)).unwrap();
        assert_eq!(set.to_string(), format!("{}:1-5", U1));
        assert!(set.contains_str(&format!("{}:4", U1)));
        assert!(!set.contains_str(&format!("{}:6", U1)));
    }

    #[test]
    fn subtract_and_subset() {
        let a = GtidSet::parse(&format!("{}:1-10", U1)).unwrap();
        let b = GtidSet::parse(&format!("{}:3-4:8", U1)).unwrap();
        assert_eq!(a.subtract(&b).to_string(), format!("{}:1-2:5-7:9-10", U1));
        assert!(b.is_subset_of(&a));
        assert!(!a.is_subset_of(&b));
    }

    #[test]
    fn encode_decode_roundtrip() {
        let set = GtidSet::parse(&format!("{}:1-100:200,{}:7", U1, U2)).unwrap();
        let bytes = set.encode();
        assert_eq!(GtidSet::decode(&bytes).unwrap(), set);
        // n_sids(8) + 2 * (16 + 8) + 3 intervals * 16
        assert_eq!(bytes.len(), 8 + 2 * 24 + 3 * 16);
    }

    #[test]
    fn empty_and_tagged() {
        assert!(GtidSet::parse("").unwrap().is_empty());
        assert!(GtidSet::parse(&format!("{}:tag:1-5", U1)).is_err());
    }
}
