//! TLS 설정 (MySQL `--ssl-mode` 와 같은 의미)
//!
//! | 모드 | 암호화 | 인증서 체인 검증 | 호스트 이름 검증 |
//! | --- | --- | --- | --- |
//! | `Disabled` | X | - | - |
//! | `Preferred` (기본) | 서버가 지원하면 O | X | X |
//! | `Required` | O (미지원 서버면 에러) | X | X |
//! | `VerifyCa` | O | O | X |
//! | `VerifyIdentity` | O | O | O |
//!
//! 실제 TLS 구현은 `tls` feature(rustls) 가 켜져 있을 때만 들어간다. feature 가 꺼져 있으면
//! `Preferred` 는 평문으로 동작하고, 그 이상의 모드는 `Unsupported` 에러를 낸다.

use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum SslMode {
    Disabled,
    Preferred,
    Required,
    VerifyCa,
    VerifyIdentity,
}

impl SslMode {
    /// TLS 없이는 연결하면 안 되는 모드인지
    pub fn is_required(&self) -> bool {
        *self >= SslMode::Required
    }
}

impl std::str::FromStr for SslMode {
    type Err = crate::error::CdcError;

    fn from_str(s: &str) -> crate::error::Result<Self> {
        Ok(match s.to_ascii_uppercase().replace('-', "_").as_str() {
            "DISABLED" => SslMode::Disabled,
            "PREFERRED" => SslMode::Preferred,
            "REQUIRED" => SslMode::Required,
            "VERIFY_CA" => SslMode::VerifyCa,
            "VERIFY_IDENTITY" => SslMode::VerifyIdentity,
            _ => {
                return Err(crate::error::CdcError::Other(format!(
                    "invalid ssl mode: {}",
                    s
                )))
            }
        })
    }
}

/// TLS 옵션
#[derive(Debug, Clone)]
pub struct SslOptions {
    pub mode: SslMode,
    /// 신뢰할 CA 인증서 (PEM). 없으면 webpki 기본 루트 인증서를 사용.
    pub ca: Option<PathBuf>,
    /// 클라이언트 인증서 (PEM, `REQUIRE X509` 계정용)
    pub cert: Option<PathBuf>,
    /// 클라이언트 개인키 (PEM)
    pub key: Option<PathBuf>,
    /// 인증서 검증에 쓸 서버 이름. 없으면 접속 host.
    pub server_name: Option<String>,
}

impl Default for SslOptions {
    fn default() -> Self {
        SslOptions {
            mode: SslMode::Preferred,
            ca: None,
            cert: None,
            key: None,
            server_name: None,
        }
    }
}

impl SslOptions {
    pub fn disabled() -> Self {
        SslOptions {
            mode: SslMode::Disabled,
            ..Default::default()
        }
    }

    pub fn with_mode(mode: SslMode) -> Self {
        SslOptions {
            mode,
            ..Default::default()
        }
    }
}

#[cfg(feature = "tls")]
pub(crate) use imp::client_config;

#[cfg(feature = "tls")]
mod imp {
    use super::{SslMode, SslOptions};
    use crate::error::{CdcError, Result};
    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::client::WebPkiServerVerifier;
    use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, CryptoProvider};
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
    use rustls::{
        CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    };
    use std::sync::Arc;

    fn tls_err(context: &str, e: impl std::fmt::Display) -> CdcError {
        CdcError::ConnectionError(format!("TLS {}: {}", context, e))
    }

    // ring provider 는 post-quantum 키 교환이 없다는 이유로 deprecated 지만, MySQL 서버와의
    // TLS 는 X25519/ECDHE 로 충분하고 aws-lc-rs 와 달리 cmake 없이 빌드된다.
    #[allow(deprecated)]
    fn provider() -> Arc<CryptoProvider> {
        Arc::new(rustls::crypto::ring::default_provider())
    }

    fn root_store(opts: &SslOptions) -> Result<RootCertStore> {
        let mut roots = RootCertStore::empty();
        match &opts.ca {
            Some(path) => {
                for cert in CertificateDer::pem_file_iter(path)
                    .map_err(|e| tls_err(&format!("CA 파일 {}", path.display()), e))?
                {
                    let cert = cert.map_err(|e| tls_err("CA 인증서 파싱", e))?;
                    roots.add(cert).map_err(|e| tls_err("CA 인증서 추가", e))?;
                }
                if roots.is_empty() {
                    return Err(tls_err(
                        "CA 파일",
                        format!("{} 에 인증서가 없습니다", path.display()),
                    ));
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        Ok(roots)
    }

    /// `Required`: 암호화만 하고 서버 인증서는 검증하지 않음 (핸드셰이크 서명은 검증)
    #[derive(Debug)]
    struct NoCertificateVerification(Arc<CryptoProvider>);

    impl ServerCertVerifier for NoCertificateVerification {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp: &[u8],
            _now: UnixTime,
        ) -> std::result::Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }

    /// `VerifyCa`: 체인은 검증하되 호스트 이름 불일치는 허용
    #[derive(Debug)]
    struct CaOnlyVerification(Arc<WebPkiServerVerifier>);

    impl ServerCertVerifier for CaOnlyVerification {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp: &[u8],
            now: UnixTime,
        ) -> std::result::Result<ServerCertVerified, rustls::Error> {
            match self
                .0
                .verify_server_cert(end_entity, intermediates, server_name, ocsp, now)
            {
                Err(rustls::Error::InvalidCertificate(
                    CertificateError::NotValidForName
                    | CertificateError::NotValidForNameContext { .. },
                )) => Ok(ServerCertVerified::assertion()),
                other => other,
            }
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            self.0.verify_tls12_signature(message, cert, dss)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            self.0.verify_tls13_signature(message, cert, dss)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.supported_verify_schemes()
        }
    }

    /// 옵션으로 rustls 클라이언트 설정과 SNI/검증용 서버 이름을 만든다
    pub(crate) fn client_config(
        opts: &SslOptions,
        host: &str,
    ) -> Result<(Arc<ClientConfig>, ServerName<'static>)> {
        let provider = provider();
        let builder = ClientConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .map_err(|e| tls_err("설정", e))?;

        let builder = match opts.mode {
            SslMode::VerifyIdentity => builder.with_root_certificates(root_store(opts)?),
            SslMode::VerifyCa => {
                let verifier = WebPkiServerVerifier::builder_with_provider(
                    Arc::new(root_store(opts)?),
                    provider,
                )
                .build()
                .map_err(|e| tls_err("검증기", e))?;
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(CaOnlyVerification(verifier)))
            }
            _ => builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoCertificateVerification(provider))),
        };

        let config = match (&opts.cert, &opts.key) {
            (Some(cert), Some(key)) => {
                let certs = CertificateDer::pem_file_iter(cert)
                    .map_err(|e| tls_err(&format!("인증서 파일 {}", cert.display()), e))?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(|e| tls_err("클라이언트 인증서 파싱", e))?;
                let key = PrivateKeyDer::from_pem_file(key)
                    .map_err(|e| tls_err(&format!("개인키 파일 {}", key.display()), e))?;
                builder
                    .with_client_auth_cert(certs, key)
                    .map_err(|e| tls_err("클라이언트 인증서", e))?
            }
            (None, None) => builder.with_no_client_auth(),
            _ => {
                return Err(tls_err(
                    "클라이언트 인증서",
                    "cert 와 key 는 함께 지정해야 합니다",
                ))
            }
        };

        let name = opts.server_name.as_deref().unwrap_or(host).to_string();
        let server_name = ServerName::try_from(name.clone())
            .map_err(|e| tls_err(&format!("서버 이름 '{}'", name), e))?;
        Ok((Arc::new(config), server_name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_modes() {
        assert_eq!(
            "verify-identity".parse::<SslMode>().unwrap(),
            SslMode::VerifyIdentity
        );
        assert_eq!("REQUIRED".parse::<SslMode>().unwrap(), SslMode::Required);
        assert!("nope".parse::<SslMode>().is_err());
        assert!(SslMode::VerifyCa.is_required());
        assert!(!SslMode::Preferred.is_required());
    }

    #[cfg(feature = "tls")]
    #[test]
    fn builds_configs() {
        for mode in [
            SslMode::Preferred,
            SslMode::Required,
            SslMode::VerifyCa,
            SslMode::VerifyIdentity,
        ] {
            let (_, name) = client_config(&SslOptions::with_mode(mode), "127.0.0.1").unwrap();
            assert!(matches!(name, rustls::pki_types::ServerName::IpAddress(_)));
        }
        let mut bad = SslOptions::with_mode(SslMode::VerifyCa);
        bad.ca = Some("/nonexistent/ca.pem".into());
        assert!(client_config(&bad, "localhost").is_err());
    }
}
