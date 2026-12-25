// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Arc;

use exn::ResultExt;
use exn::bail;
use exn::ensure;
use serde::Deserialize;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::ClientConfig;
use tokio_rustls::rustls::DigitallySignedStruct;
use tokio_rustls::rustls::Error;
use tokio_rustls::rustls::RootCertStore;
use tokio_rustls::rustls::SignatureScheme;
use tokio_rustls::rustls::client::danger::HandshakeSignatureValid;
use tokio_rustls::rustls::client::danger::ServerCertVerified;
use tokio_rustls::rustls::client::danger::ServerCertVerifier;
use tokio_rustls::rustls::client::verify_server_cert_signed_by_trust_anchor;
use tokio_rustls::rustls::crypto::WebPkiSupportedAlgorithms;
use tokio_rustls::rustls::crypto::{self};
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::pki_types::UnixTime;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::server::ParsedCertificate;

use crate::PgError;
use crate::Result;
use crate::Source;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SslMode {
    Disable,
    #[default]
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl From<SslMode> for tokio_postgres::config::SslMode {
    fn from(mode: SslMode) -> Self {
        match mode {
            SslMode::Disable => Self::Disable,
            SslMode::Prefer => Self::Prefer,
            _ => Self::Require,
        }
    }
}

pub(crate) trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}

async fn negotiate(socket: &mut impl Socket, mode: SslMode) -> Result<bool> {
    if mode == SslMode::Disable {
        return Ok(false);
    }
    let mut request = bytes::BytesMut::new();
    postgres_protocol::message::frontend::ssl_request(&mut request);
    socket
        .write_all(&request)
        .await
        .or_raise(|| PgError::new("failed to send PostgreSQL SSLRequest"))?;
    match socket
        .read_u8()
        .await
        .or_raise(|| PgError::new("failed to read PostgreSQL SSLRequest response"))?
    {
        b'S' => Ok(true),
        b'N' if mode == SslMode::Prefer => Ok(false),
        b'N' => bail!(PgError::new("PostgreSQL server refused TLS")),
        other => bail!(PgError::new(format!(
            "invalid PostgreSQL SSLRequest response {other}"
        ))),
    }
}

impl Source {
    pub(crate) async fn connect_socket(&self) -> Result<Box<dyn Socket>> {
        let mut socket = TcpStream::connect((self.host.as_str(), self.port))
            .await
            .or_raise(|| {
                PgError::new(format!(
                    "failed to connect to PostgreSQL at {}:{}",
                    self.host, self.port
                ))
            })?;
        if !negotiate(&mut socket, self.sslmode.unwrap_or_default()).await? {
            return Ok(Box::new(socket));
        }
        let connector = TlsConnector::from(Arc::new(self.tls_config()?));
        let name = ServerName::try_from(self.host.clone())
            .or_raise(|| PgError::new(format!("invalid TLS server name '{}'", self.host)))?;
        let tls = connector.connect(name, socket).await.or_raise(|| {
            PgError::new(format!("PostgreSQL TLS handshake failed for {}", self.host))
        })?;
        Ok(Box::new(tls))
    }

    pub(crate) fn tls_config(&self) -> Result<ClientConfig> {
        let mode = self.sslmode.unwrap_or_default();
        // Use the same ring provider as reqwest, including in builds with multiple providers.
        #[expect(
            deprecated,
            reason = "rustls 0.23.48 marks ring deprecated for lacking PQ key exchange; kept aligned with reqwest"
        )]
        let provider = crypto::ring::default_provider();
        let builder = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .or_raise(|| PgError::new("failed to initialize rustls client config"))?;
        let algorithms = builder.crypto_provider().signature_verification_algorithms;
        let mut roots = None;
        if matches!(mode, SslMode::VerifyCa | SslMode::VerifyFull) {
            let mut store =
                RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            store.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            if let Some(path) = &self.sslrootcert {
                let certs = CertificateDer::pem_file_iter(path)
                    .or_raise(|| PgError::new(format!("opening sslrootcert {}", path.display())))?
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .or_raise(|| PgError::new(format!("parsing sslrootcert {}", path.display())))?;
                ensure!(
                    !certs.is_empty(),
                    PgError::new("sslrootcert contains no certificates")
                );
                for cert in certs {
                    store.add(cert).or_raise(|| {
                        PgError::new(format!(
                            "adding certificate from sslrootcert {}",
                            path.display()
                        ))
                    })?;
                }
            }
            if mode == SslMode::VerifyFull {
                return Ok(builder.with_root_certificates(store).with_no_client_auth());
            }
            roots = Some(store);
        }
        Ok(builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(WithoutHostname { roots, algorithms }))
            .with_no_client_auth())
    }
}

// verify-ca checks the full chain without matching the hostname. Encryption-only
// modes skip chain validation, but still verify the TLS handshake signatures.
#[derive(Debug)]
struct WithoutHostname {
    roots: Option<RootCertStore>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for WithoutHostname {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, Error> {
        if let Some(roots) = &self.roots {
            verify_server_cert_signed_by_trust_anchor(
                &ParsedCertificate::try_from(cert)?,
                roots,
                intermediates,
                now,
                self.algorithms.all,
            )?;
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls12_signature(message, cert, dss, &self.algorithms)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, Error> {
        crypto::verify_tls13_signature(message, cert, dss, &self.algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[test]
fn ssl_request_framing_and_downgrade() {
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        for (reply, mode, expected) in [
            (b'S', SslMode::Prefer, Some(true)),
            (b'N', SslMode::Prefer, Some(false)),
            (b'N', SslMode::Require, None),
            (b'?', SslMode::Prefer, None),
        ] {
            let (mut client, mut server) = tokio::io::duplex(8);
            server.write_u8(reply).await.unwrap();
            assert_eq!(negotiate(&mut client, mode).await.ok(), expected);
            assert_eq!(server.read_u32().await.unwrap(), 8);
            assert_eq!(server.read_u32().await.unwrap(), 80877103);
        }
    });
}
