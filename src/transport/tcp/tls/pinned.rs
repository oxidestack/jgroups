//! The verifier of a pinned configuration. Its own, because rustls-webpki reads no version 1 certificate, and narrow:
//! it builds no path and reads no extension, so a certificate is either one of the configured ones or it is refused.

use std::sync::Arc;

use tokio_rustls::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use tokio_rustls::rustls::crypto::{CryptoProvider, WebPkiSupportedAlgorithms, verify_tls13_signature_with_raw_key};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, SubjectPublicKeyInfoDer, UnixTime};
use tokio_rustls::rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use tokio_rustls::rustls::sign::{CertifiedKey, SingleCertAndKey};
use tokio_rustls::rustls::{CertificateError, DigitallySignedStruct, DistinguishedName, Error, InconsistentKeys, PeerIncompatible, SignatureScheme};
use x509_cert::Certificate;
use x509_cert::der::{Decode, Encode};

/// What is read of a certificate.
#[derive(Debug)]
struct Parsed {
    public_key: Vec<u8>,
    /// Seconds since 1970, as the certificate states them; both ends are inside the validity, as in the JDK.
    not_before: u64,
    not_after: u64,
}

/// A certificate that does not parse whole, with nothing after it, is refused: nothing about it can then be checked.
fn parse(der: &CertificateDer<'_>) -> Result<Parsed, Error> {
    let bad = |_| Error::InvalidCertificate(CertificateError::BadEncoding);
    let certificate = Certificate::from_der(der).map_err(bad)?.tbs_certificate;
    Ok(Parsed {
        public_key: certificate.subject_public_key_info.to_der().map_err(bad)?,
        not_before: certificate.validity.not_before.to_unix_duration().as_secs(),
        not_after: certificate.validity.not_after.to_unix_duration().as_secs(),
    })
}

/// The node's own certificate and key. The key is checked against the certificate here, as rustls' own check reads the
/// certificate with webpki.
pub(super) fn own_key(provider: &CryptoProvider, cert: CertificateDer<'static>, key: PrivateKeyDer<'static>) -> Result<Arc<SingleCertAndKey>, Error> {
    let key = provider.key_provider.load_private_key(key)?;
    let stated = parse(&cert)?.public_key;
    match key.public_key() {
        Some(public) if public.as_ref() == stated.as_slice() => {}
        Some(_) => return Err(Error::InconsistentKeys(InconsistentKeys::KeyMismatch)),
        None => return Err(Error::InconsistentKeys(InconsistentKeys::Unknown)),
    }
    Ok(Arc::new(SingleCertAndKey::from(CertifiedKey::new(vec![cert], key))))
}

/// One trusted certificate, read when it was configured.
#[derive(Debug)]
struct Pin {
    der: CertificateDer<'static>,
    parsed: Parsed,
}

#[derive(Debug)]
pub(super) struct Pins {
    trusted: Box<[Pin]>,
    algorithms: WebPkiSupportedAlgorithms,
}

impl Pins {
    /// Every certificate is read now, not at the first handshake: this is when the application can be told that one
    /// cannot be.
    pub(super) fn new(trusted: Vec<CertificateDer<'static>>, algorithms: WebPkiSupportedAlgorithms) -> Result<Pins, Error> {
        if trusted.is_empty() {
            return Err(Error::General("no trusted certificate".into()));
        }
        let trusted = trusted.into_iter().map(|der| parse(&der).map(|parsed| Pin { der, parsed })).collect::<Result<_, _>>()?;
        Ok(Pins { trusted, algorithms })
    }

    /// The trusted certificate that is `cert`, whole: not its name or its key, as the key's holder could sign others
    /// (which the JDK accepts: a deliberate deviation).
    /// What a peer sends is only compared, never parsed, so one that cannot be parsed is refused here with the rest.
    fn pin(&self, cert: &CertificateDer<'_>) -> Result<&Parsed, Error> {
        let pin = self.trusted.iter().find(|pin| pin.der.as_ref() == cert.as_ref());
        pin.map(|pin| &pin.parsed).ok_or(Error::InvalidCertificate(CertificateError::UnknownIssuer))
    }

    /// Whether a peer may present `cert` at `now`. Whatever the peer sends after it is not looked at.
    fn verify(&self, cert: &CertificateDer<'_>, now: UnixTime) -> Result<(), Error> {
        let pin = self.pin(cert)?;
        // a deliberate deviation: the JDK's trust manager does not look at the validity of a certificate it trusts
        valid_at(pin.not_before, pin.not_after, now)
    }

    /// The certificate is public: only this signature over the handshake shows that the peer has its key.
    fn verify_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        let key = SubjectPublicKeyInfoDer::from(self.pin(cert)?.public_key.as_slice());
        verify_tls13_signature_with_raw_key(message, &key, signature, &self.algorithms)
    }
}

fn valid_at(not_before: u64, not_after: u64, now: UnixTime) -> Result<(), Error> {
    let time = UnixTime::since_unix_epoch;
    let seconds = std::time::Duration::from_secs;
    if now.as_secs() < not_before {
        let error = CertificateError::NotValidYetContext { time: now, not_before: time(seconds(not_before)) };
        return Err(Error::InvalidCertificate(error));
    }
    if now.as_secs() > not_after {
        let error = CertificateError::ExpiredContext { time: now, not_after: time(seconds(not_after)) };
        return Err(Error::InvalidCertificate(error));
    }
    Ok(())
}

/// The configurations that use these are TLS 1.3 only, so this is not reached.
fn no_tls12() -> Result<HandshakeSignatureValid, Error> {
    Err(Error::PeerIncompatible(PeerIncompatible::Tls12NotOfferedOrEnabled))
}

impl ServerCertVerifier for Pins {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        self.verify(end_entity, now).map(|()| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        no_tls12()
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify_signature(message, cert, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

// `client_auth_mandatory` is left at its default, true: a client without a certificate is refused
impl ClientCertVerifier for Pins {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        // no hint: a client then offers the certificate it has
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> Result<ClientCertVerified, Error> {
        self.verify(end_entity, now).map(|()| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        no_tls12()
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.verify_signature(message, cert, signature)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_ends_of_the_validity_are_inside_it() {
        let at = |seconds| UnixTime::since_unix_epoch(std::time::Duration::from_secs(seconds));
        assert!(valid_at(10, 20, at(9)).is_err());
        assert!(valid_at(10, 20, at(10)).is_ok());
        assert!(valid_at(10, 20, at(20)).is_ok());
        assert!(valid_at(10, 20, at(21)).is_err());
    }
}
