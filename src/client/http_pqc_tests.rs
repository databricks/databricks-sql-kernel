// Copyright (c) 2026 Databricks, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::Mutex;

use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use rustls::crypto::aws_lc_rs::kx_group;
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::version::{TLS12, TLS13};
use rustls::{HandshakeKind, NamedGroup, ProtocolVersion, ServerConfig, SupportedProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use super::tls_tests::test_client;
use super::*;

/// What the test server saw in one handshake.
#[derive(Debug)]
struct Seen {
    offered: Vec<NamedGroup>,
    group: Option<NamedGroup>,
    kind: Option<HandshakeKind>,
    version: Option<ProtocolVersion>,
}

/// Serves the certificate and records the groups the client offered.
#[derive(Debug)]
struct RecordOffer {
    key: Arc<CertifiedKey>,
    offered: Mutex<Vec<NamedGroup>>,
}

impl ResolvesServerCert for RecordOffer {
    fn resolve(&self, hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        *self.offered.lock().unwrap() = hello.named_groups().unwrap_or_default().to_vec();
        Some(Arc::clone(&self.key))
    }
}

/// Connects the kernel's client to a server that accepts only `groups` and `versions`.
async fn handshake(
    groups: &[&'static dyn SupportedKxGroup],
    versions: &[&'static SupportedProtocolVersion],
) -> Seen {
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "Key exchange test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let server_key = KeyPair::generate().unwrap();
    let server_cert = CertificateParams::new(vec!["127.0.0.1".to_string()])
        .unwrap()
        .signed_by(&server_key, &issuer)
        .unwrap();

    let provider = Arc::new(CryptoProvider {
        kx_groups: groups.to_vec(),
        ..rustls::crypto::aws_lc_rs::default_provider()
    });
    let key = CertifiedKey::from_der(
        vec![server_cert.der().clone()],
        PrivateKeyDer::from(PrivatePkcs8KeyDer::from(server_key.serialize_der())),
        &provider,
    )
    .unwrap();
    let resolver = Arc::new(RecordOffer {
        key: Arc::new(key),
        offered: Mutex::default(),
    });
    let tls = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_cert_resolver(resolver.clone());
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let socket = listener.accept().await.unwrap().0;
        let mut stream = acceptor.accept(socket).await.unwrap();
        let (_, connection) = stream.get_ref();
        let negotiated = (
            connection
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
            connection.handshake_kind(),
            connection.protocol_version(),
        );
        let mut buffer = [0; 1024];
        let _ = stream.read(&mut buffer).await;
        stream
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let _ = stream.shutdown().await;
        negotiated
    });

    let mut config = HttpClientConfig::default();
    config.tls.trusted_certificate_pem = Some(ca_cert.pem().into_bytes());
    let client = test_client(config, Duration::from_secs(10));
    let response = client
        .inner()
        .get(format!("https://{address}/"))
        .send()
        .await
        .expect("handshake completes");
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let (group, kind, version) = server.await.unwrap();
    let offered = resolver.offered.lock().unwrap().clone();
    Seen {
        offered,
        group,
        kind,
        version,
    }
}

#[tokio::test]
async fn pq_server_negotiates_x25519mlkem768_without_retry() {
    run_child("client::http::pqc_tests::pq_server_child", false).await;
}

#[tokio::test]
#[ignore = "child process of pq_server_negotiates_x25519mlkem768_without_retry"]
async fn pq_server_child() {
    if std::env::var_os("PQC_TEST_CHILD").is_none() {
        return;
    }
    let seen = handshake(&[kx_group::X25519MLKEM768], &[&TLS13]).await;
    assert_eq!(
        seen.offered.first(),
        Some(&NamedGroup::X25519MLKEM768),
        "{seen:?}"
    );
    assert!(seen.offered.contains(&NamedGroup::X25519), "{seen:?}");
    assert_eq!(seen.group, Some(NamedGroup::X25519MLKEM768), "{seen:?}");
    assert_eq!(seen.kind, Some(HandshakeKind::Full), "{seen:?}");
}

#[tokio::test]
async fn x25519_server_negotiates_without_retry() {
    let seen = handshake(&[kx_group::X25519], &[&TLS13]).await;
    assert_eq!(seen.group, Some(NamedGroup::X25519), "{seen:?}");
    assert_eq!(seen.kind, Some(HandshakeKind::Full), "{seen:?}");
}

#[tokio::test]
async fn p384_server_falls_back_through_hello_retry() {
    let seen = handshake(&[kx_group::SECP384R1], &[&TLS13]).await;
    assert_eq!(seen.group, Some(NamedGroup::secp384r1), "{seen:?}");
    assert_eq!(
        seen.kind,
        Some(HandshakeKind::FullWithHelloRetryRequest),
        "{seen:?}"
    );
}

#[tokio::test]
async fn tls12_server_still_connects() {
    let groups = rustls::crypto::aws_lc_rs::default_provider().kx_groups;
    let seen = handshake(&groups, &[&TLS12]).await;
    assert_eq!(seen.version, Some(ProtocolVersion::TLSv1_2), "{seen:?}");
}

#[tokio::test]
async fn disable_pqc_offers_only_classical_groups() {
    run_child("client::http::pqc_tests::disable_pqc_child", true).await;
}

#[tokio::test]
#[ignore = "child process of disable_pqc_offers_only_classical_groups"]
async fn disable_pqc_child() {
    if std::env::var_os("PQC_TEST_CHILD").is_none() {
        return;
    }
    let groups = rustls::crypto::aws_lc_rs::default_provider().kx_groups;
    let seen = handshake(&groups, &[&TLS13]).await;
    assert_eq!(
        seen.offered,
        [
            NamedGroup::X25519,
            NamedGroup::secp256r1,
            NamedGroup::secp384r1
        ],
        "{seen:?}"
    );
}

/// The kernel reads `DATABRICKS_KERNEL_DISABLE_PQC` once per process, so tests that depend
/// on it run the ignored test `name` in a child with the variable set or removed.
async fn run_child(name: &str, disable_pqc: bool) {
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([name, "--exact", "--ignored", "--test-threads=1"])
        .env("PQC_TEST_CHILD", "1");
    if disable_pqc {
        command.env("DATABRICKS_KERNEL_DISABLE_PQC", "1");
    } else {
        command.env_remove("DATABRICKS_KERNEL_DISABLE_PQC");
    }
    let output = tokio::task::spawn_blocking(move || command.output().unwrap())
        .await
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
