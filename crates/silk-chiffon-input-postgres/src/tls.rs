//! The TLS connector for each `sslmode`.

use std::{path::Path, sync::Arc};

use anyhow::{Context, Result, bail, ensure};
use postgres_rustls::{MakeTlsConnector, tokio_rustls::TlsConnector};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        verify_server_cert_signed_by_trust_anchor,
    },
    crypto::{
        WebPkiSupportedAlgorithms, aws_lc_rs, verify_tls12_signature, verify_tls13_signature,
    },
    pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
    server::ParsedCertificate,
};
use rustls_platform_verifier::Verifier;

use crate::reference::{TlsMode, TlsSettings};

/// Returns `None` if the connection does not use TLS.
pub(crate) fn connector(settings: &TlsSettings) -> Result<Option<MakeTlsConnector>> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let roots = match &settings.root_certificate {
        Some(path) if settings.mode != TlsMode::Disable => Some(
            read_roots(path)
                .with_context(|| format!("cannot read the root certificate file {path:?}"))?,
        ),
        _ => None,
    };
    let any_name = |roots| {
        Arc::new(AnyNameVerifier {
            roots,
            algorithms: provider.signature_verification_algorithms,
        })
    };
    let verifier: Arc<dyn ServerCertVerifier> = match (settings.mode, roots) {
        (TlsMode::Disable, _) => return Ok(None),
        (TlsMode::Require, roots) => any_name(roots),
        (TlsMode::VerifyCa, Some(roots)) => any_name(Some(roots)),
        // as in libpq, because the system trusts authorities that give anyone a certificate
        (TlsMode::VerifyCa, None) => bail!("sslmode=verify-ca needs sslrootcert"),
        (TlsMode::VerifyFull, Some(roots)) => {
            WebPkiServerVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
                .build()?
        }
        (TlsMode::VerifyFull, None) => Arc::new(Verifier::new(Arc::clone(&provider))?),
    };
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth();
    Ok(Some(MakeTlsConnector::new(TlsConnector::from(Arc::new(
        config,
    )))))
}

fn read_roots(path: &Path) -> Result<RootCertStore> {
    let mut roots = RootCertStore::empty();
    for certificate in CertificateDer::pem_file_iter(path)? {
        roots.add(certificate?)?;
    }
    ensure!(!roots.is_empty(), "it has no certificates in PEM format");
    Ok(roots)
}

/// Accepts a certificate for any server name.
#[derive(Debug)]
struct AnyNameVerifier {
    /// `None` also accepts a certificate from any authority.
    roots: Option<RootCertStore>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl ServerCertVerifier for AnyNameVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if let Some(roots) = &self.roots {
            verify_server_cert_signed_by_trust_anchor(
                &ParsedCertificate::try_from(end_entity)?,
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
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use tempfile::NamedTempFile;

    use super::*;

    fn error(mode: TlsMode, root_certificate: Option<PathBuf>) -> String {
        let settings = TlsSettings {
            mode,
            root_certificate,
        };
        format!("{:#}", connector(&settings).err().unwrap())
    }

    #[test]
    fn verify_ca_needs_a_root_certificate() {
        let error = error(TlsMode::VerifyCa, None);
        assert!(error.contains("sslrootcert"), "{error}");
    }

    #[test]
    fn a_root_certificate_file_without_certificates_is_an_error() {
        let empty = NamedTempFile::new().unwrap();
        for path in ["/does/not/exist".into(), empty.path().to_owned()] {
            for mode in [TlsMode::VerifyCa, TlsMode::VerifyFull] {
                let error = error(mode, Some(path.clone()));
                assert!(error.contains(path.to_str().unwrap()), "{error}");
            }
        }
    }
}
