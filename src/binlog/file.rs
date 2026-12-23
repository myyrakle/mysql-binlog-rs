//! 로컬 binlog 파일 리더
//!
//! 파일 = 매직 넘버 `\xfebin` + 이벤트들. 첫 이벤트는 FORMAT_DESCRIPTION.

use super::constants::{BINLOG_MAGIC, EVENT_HEADER_LEN};
use super::event::{BinlogEvent, EventDecoder, EventHeader};
use crate::error::{CdcError, Result};
use std::fs::File;
use std::io::{BufReader, ErrorKind, Read};
use std::path::Path;

pub struct BinlogFileReader<R: Read> {
    reader: R,
    decoder: EventDecoder,
    position: u64,
}

impl BinlogFileReader<BufReader<File>> {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let f = File::open(path)?;
        Self::new(BufReader::new(f))
    }
}

impl<R: Read> BinlogFileReader<R> {
    pub fn new(mut reader: R) -> Result<Self> {
        let mut magic = [0u8; 4];
        reader.read_exact(&mut magic)?;
        if magic != BINLOG_MAGIC {
            return Err(CdcError::parse("not a binlog file (bad magic number)"));
        }
        Ok(BinlogFileReader {
            reader,
            decoder: EventDecoder::new(),
            position: 4,
        })
    }

    /// 다음 이벤트의 파일 내 위치
    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn decoder(&self) -> &EventDecoder {
        &self.decoder
    }

    /// 다음 이벤트. 파일 끝이면 `None`.
    pub fn next_event(&mut self) -> Result<Option<BinlogEvent>> {
        let mut header = [0u8; EVENT_HEADER_LEN];
        match self.reader.read_exact(&mut header) {
            Ok(()) => {}
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let h = EventHeader::parse(&header)?;
        let size = h.event_size as usize;
        if size < EVENT_HEADER_LEN {
            return Err(CdcError::parse(format!("invalid event size {}", size)));
        }
        let mut raw = header.to_vec();
        raw.resize(size, 0);
        self.reader.read_exact(&mut raw[EVENT_HEADER_LEN..])?;
        self.position += size as u64;
        self.decoder.decode(&raw).map(Some)
    }
}

impl<R: Read> Iterator for BinlogFileReader<R> {
    type Item = Result<BinlogEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_event().transpose()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binlog::constants::EventType;
    use crate::binlog::event::EventData;
    use crate::buf::WriteExt;
    use crate::crypto::crc32::crc32;

    fn event(t: EventType, body: &[u8]) -> Vec<u8> {
        let mut e = Vec::new();
        e.put_u32(0);
        e.put_u8(t.as_u8());
        e.put_u32(1);
        e.put_u32((EVENT_HEADER_LEN + body.len() + 4) as u32);
        e.put_u32(0);
        e.put_u16(0);
        e.extend_from_slice(body);
        let c = crc32(&e);
        e.put_u32(c);
        e
    }

    #[test]
    fn reads_file() {
        let mut fde = Vec::new();
        fde.put_u16(4);
        let mut sv = b"8.0.36".to_vec();
        sv.resize(50, 0);
        fde.extend_from_slice(&sv);
        fde.put_u32(0);
        fde.put_u8(19);
        fde.extend_from_slice(&[0u8; 41]);
        fde.put_u8(1);

        let mut file = BINLOG_MAGIC.to_vec();
        file.extend(event(EventType::FormatDescription, &fde));
        file.extend(event(EventType::Stop, &[]));

        let mut r = BinlogFileReader::new(&file[..]).unwrap();
        let events: Vec<_> = r.by_ref().collect::<Result<_>>().unwrap();
        assert_eq!(events.len(), 2);
        assert!(matches!(events[1].data, EventData::Stop));
        assert_eq!(r.position(), file.len() as u64);
        assert!(BinlogFileReader::new(&b"nope"[..]).is_err());
    }
}
