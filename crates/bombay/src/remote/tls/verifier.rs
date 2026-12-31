//! The two ends of one handshake, each checking the carrier of the other.

use core::fmt;
use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls13_signature_with_raw_key};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, Error as TlsError, OtherError,
    SignatureScheme,
};
use rustls_pki_types::{CertificateDer, ServerName, SubjectPublicKeyInfoDer, UnixTime};
use x509_parser::prelude::{FromDer, X509Certificate};

use super::super::mesh::MeshIdentity;
use super::policy::{CarrierRefusal, LinkPolicy};

/// What both ends of a handshake share.
pub(super) struct CarrierCheck<Id> {
    policy: Arc<LinkPolicy<Id>>,
    provider: Arc<CryptoProvider>,
}

impl<Id: MeshIdentity> CarrierCheck<Id> {
    pub(super) const fn new(policy: Arc<LinkPolicy<Id>>, provider: Arc<CryptoProvider>) -> Self {
        Self { policy, provider }
    }

    fn check(&self, carrier: &CertificateDer<'_>) -> Result<(), TlsError> {
        self.policy.verify(carrier).map(drop).map_err(|refusal| {
            let refusal = Arc::new(refusal);
            self.policy.note(&refusal);
            refused_carrier(refusal)
        })
    }

    /// The carrier's own key signs the handshake; the binding ties that key to a node.
    fn check_signature(
        &self,
        message: &[u8],
        carrier: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        let (_, certificate) = X509Certificate::from_der(carrier)
            .map_err(|cause| refused_carrier(Arc::new(CarrierRefusal::Certificate(cause))))?;
        verify_tls13_signature_with_raw_key(
            message,
            &SubjectPublicKeyInfoDer::from(certificate.public_key().raw),
            signature,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn refused_carrier(refusal: Arc<CarrierRefusal>) -> TlsError {
    TlsError::InvalidCertificate(CertificateError::Other(OtherError(refusal)))
}

fn refused_tls12() -> TlsError {
    TlsError::General("a carrier only signs TLS 1.3 handshakes".to_owned())
}

/// Accepts the server that a dialed link reached.
pub(super) struct KeriServerCertVerifier<Id>(pub(super) CarrierCheck<Id>);

/// Accepts the client that dialed this node's listener.
pub(super) struct KeriClientCertVerifier<Id>(pub(super) CarrierCheck<Id>);

impl<Id> fmt::Debug for KeriServerCertVerifier<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeriServerCertVerifier")
            .finish_non_exhaustive()
    }
}

impl<Id> fmt::Debug for KeriClientCertVerifier<Id> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeriClientCertVerifier")
            .finish_non_exhaustive()
    }
}

impl<Id: MeshIdentity> ServerCertVerifier for KeriServerCertVerifier<Id> {
    /// The host name is not checked: an address is a route, and the node is the identity.
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, TlsError> {
        self.0
            .check(end_entity)
            .map(|()| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Err(refused_tls12())
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.0.check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.schemes()
    }
}

impl<Id: MeshIdentity> ClientCertVerifier for KeriClientCertVerifier<Id> {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, TlsError> {
        self.0
            .check(end_entity)
            .map(|()| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        Err(refused_tls12())
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, TlsError> {
        self.0.check_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.schemes()
    }
}
