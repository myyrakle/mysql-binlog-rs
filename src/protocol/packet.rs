//! MySQL 패킷 채널
//!
//! 패킷 = 3바이트 payload 길이 + 1바이트 sequence id + payload.
//! payload 가 0xFFFFFF 바이트 이상이면 여러 패킷으로 나뉘어 전송된다 (binlog 이벤트도 동일).

use crate::error::{CdcError, Result};
use std::io::{BufReader, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

pub const MAX_PAYLOAD_LEN: usize = 0xFF_FFFF;

/// 평문 TCP 또는 TLS 위의 바이트 스트림
enum Transport {
    Plain(TcpStream),
    #[cfg(feature = "tls")]
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Transport::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => s.read(buf),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Transport::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => s.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Transport::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            Transport::Tls(s) => s.flush(),
        }
    }
}

pub struct PacketStream {
    io: BufReader<Transport>,
    /// timeout 설정과 강제 종료용 소켓 핸들 (TLS 여부와 무관하게 같은 소켓)
    socket: TcpStream,
    seq: u8,
}

impl PacketStream {
    pub fn connect(host: &str, port: u16, timeout: Option<Duration>) -> Result<Self> {
        let addrs: Vec<_> = (host, port)
            .to_socket_addrs()
            .map_err(|e| {
                CdcError::ConnectionError(format!("{}:{} 주소 해석 실패: {}", host, port, e))
            })?
            .collect();

        let mut last_err = None;
        for addr in addrs {
            let res = match timeout {
                Some(t) => TcpStream::connect_timeout(&addr, t),
                None => TcpStream::connect(addr),
            };
            match res {
                Ok(stream) => return Self::from_stream(stream),
                Err(e) => last_err = Some(e),
            }
        }
        Err(CdcError::ConnectionError(format!(
            "{}:{} 연결 실패: {}",
            host,
            port,
            last_err
                .map(|e| e.to_string())
                .unwrap_or_else(|| "주소 없음".to_string())
        )))
    }

    pub fn from_stream(stream: TcpStream) -> Result<Self> {
        stream.set_nodelay(true)?;
        let socket = stream.try_clone()?;
        Ok(PacketStream {
            io: BufReader::with_capacity(64 * 1024, Transport::Plain(stream)),
            socket,
            seq: 0,
        })
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<()> {
        self.socket.set_read_timeout(timeout)?;
        Ok(())
    }

    pub fn is_tls(&self) -> bool {
        #[cfg(feature = "tls")]
        if let Transport::Tls(_) = self.io.get_ref() {
            return true;
        }
        false
    }

    /// SSLRequest 를 보낸 직후 호출: 같은 소켓 위에서 TLS 핸드셰이크를 하고 전환한다
    #[cfg(feature = "tls")]
    pub fn upgrade_tls(
        &mut self,
        config: std::sync::Arc<rustls::ClientConfig>,
        server_name: rustls::pki_types::ServerName<'static>,
    ) -> Result<()> {
        if !self.io.buffer().is_empty() {
            return Err(CdcError::protocol("unexpected data before TLS handshake"));
        }
        let conn = rustls::ClientConnection::new(config, server_name)
            .map_err(|e| CdcError::ConnectionError(format!("TLS: {}", e)))?;
        let mut tls = rustls::StreamOwned::new(conn, self.socket.try_clone()?);
        while tls.conn.is_handshaking() {
            tls.conn
                .complete_io(&mut tls.sock)
                .map_err(|e| CdcError::ConnectionError(format!("TLS 핸드셰이크 실패: {}", e)))?;
        }
        self.io = BufReader::with_capacity(64 * 1024, Transport::Tls(Box::new(tls)));
        Ok(())
    }

    /// 협상된 TLS 버전과 cipher suite (디버깅용)
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<String> {
        match self.io.get_ref() {
            Transport::Tls(s) => Some(format!(
                "{:?} {:?}",
                s.conn.protocol_version()?,
                s.conn.negotiated_cipher_suite()?.suite()
            )),
            Transport::Plain(_) => None,
        }
    }

    /// 새 커맨드를 시작할 때 sequence id 를 0 으로 초기화
    pub fn reset_seq(&mut self) {
        self.seq = 0;
    }

    /// 논리 패킷 하나 읽기 (분할 패킷은 합쳐서 반환)
    pub fn read_packet(&mut self) -> Result<Vec<u8>> {
        let mut payload = Vec::new();
        loop {
            let mut header = [0u8; 4];
            self.io.read_exact(&mut header)?;
            let len = u32::from_le_bytes([header[0], header[1], header[2], 0]) as usize;
            let seq = header[3];
            if seq != self.seq {
                return Err(CdcError::protocol(format!(
                    "packet out of order: expected seq {}, got {}",
                    self.seq, seq
                )));
            }
            self.seq = seq.wrapping_add(1);

            let start = payload.len();
            payload.resize(start + len, 0);
            self.io.read_exact(&mut payload[start..])?;

            if len < MAX_PAYLOAD_LEN {
                return Ok(payload);
            }
        }
    }

    /// 논리 패킷 하나 쓰기 (필요하면 분할)
    pub fn write_packet(&mut self, payload: &[u8]) -> Result<()> {
        let mut buf = Vec::with_capacity(payload.len() + 4);
        let chunks = payload.chunks(MAX_PAYLOAD_LEN).peekable();
        let mut last_len = 0;
        if payload.is_empty() {
            self.push_header(&mut buf, 0);
        }
        for chunk in chunks {
            self.push_header(&mut buf, chunk.len());
            buf.extend_from_slice(chunk);
            last_len = chunk.len();
        }
        // payload 길이가 정확히 MAX_PAYLOAD_LEN 의 배수이면 빈 패킷으로 끝을 알린다
        if last_len == MAX_PAYLOAD_LEN {
            self.push_header(&mut buf, 0);
        }
        let w = self.io.get_mut();
        w.write_all(&buf)?;
        w.flush()?;
        Ok(())
    }

    fn push_header(&mut self, buf: &mut Vec<u8>, len: usize) {
        buf.extend_from_slice(&(len as u32).to_le_bytes()[..3]);
        buf.push(self.seq);
        self.seq = self.seq.wrapping_add(1);
    }

    pub fn shutdown(&self) {
        let _ = self.socket.shutdown(std::net::Shutdown::Both);
    }

    /// 다른 스레드에서 연결을 끊을 수 있도록 소켓 핸들 복제
    pub fn try_clone_socket(&self) -> Result<TcpStream> {
        Ok(self.socket.try_clone()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn split_and_join_large_packets() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let payload: Vec<u8> = (0..MAX_PAYLOAD_LEN * 2 + 10).map(|i| i as u8).collect();
        let expected = payload.clone();

        let server = std::thread::spawn(move || {
            let (s, _) = listener.accept().unwrap();
            let mut ps = PacketStream::from_stream(s).unwrap();
            let a = ps.read_packet().unwrap();
            let b = ps.read_packet().unwrap();
            (a, b)
        });

        let mut client = PacketStream::connect("127.0.0.1", addr.port(), None).unwrap();
        client.write_packet(&payload).unwrap();
        client.write_packet(&vec![7u8; MAX_PAYLOAD_LEN]).unwrap();
        let (a, b) = server.join().unwrap();
        assert_eq!(a, expected);
        assert_eq!(b.len(), MAX_PAYLOAD_LEN);
    }
}
