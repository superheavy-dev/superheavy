use super::*;

fn leaf(name: &str) -> rcgen::CertifiedKey<rcgen::KeyPair> {
    rcgen::generate_simple_self_signed(vec![name.into()]).unwrap()
}

#[tokio::test(start_paused = true)]
async fn startup_rotation_is_observed() {
    let tmp = tempfile::tempdir().unwrap();
    let certificate = tmp.path().join("cert.pem");
    let private_key = tmp.path().join("key.pem");
    let first = leaf("localhost");
    let next = leaf("localhost");
    std::fs::write(&certificate, first.cert.pem()).unwrap();
    std::fs::write(&private_key, first.signing_key.serialize_pem()).unwrap();
    let config = config::Tls::Files(config::CertificateFiles {
        certificate: certificate.clone(),
        private_key: private_key.clone(),
    });
    let tls = Tls::new(&config).unwrap();
    std::fs::write(certificate, next.cert.pem()).unwrap();
    std::fs::write(private_key, next.signing_key.serialize_pem()).unwrap();
    tls.maintain(Arc::new(Metrics::default()));
    tokio::task::yield_now().await;
    for _ in 0..3 {
        tokio::time::advance(FILE_POLL + Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }
    let cert = &tls.certificates.current().unwrap().key.cert[0];
    assert_eq!(
        cert,
        next.cert.der(),
        "valid new pair still not loaded after three polls; old certificate still served: {}",
        cert == first.cert.der()
    );
}

fn kept(directory: &url::Url, certified: &rcgen::CertifiedKey<rcgen::KeyPair>) -> Vec<u8> {
    serde_json::to_vec(&KeptCertificate {
        directory: directory.to_string(),
        chain: certified.cert.pem(),
        private_key: certified.signing_key.serialize_pem(),
    })
    .unwrap()
}

fn served_leaf(config: &config::Tls) -> Option<CertificateDer<'static>> {
    Tls::new(config)
        .unwrap()
        .certificates
        .current()
        .map(|served| served.key.cert[0].clone())
}

#[test]
fn interrupted_state_commit_preserves_a_certificate() {
    let tmp = tempfile::tempdir().unwrap();
    let acme = Acme {
        identifiers: vec![AcmeIdentifier::Dns("a.example.com".into())],
        state: tmp.path().into(),
        directory: "https://127.0.0.1:9999/dir".parse().unwrap(),
    };
    let renewer = Renewer {
        acme: acme.clone(),
        ca_root: None,
    };
    renewer.prepare().unwrap();
    let config = config::Tls::Acme(acme.clone());
    let first = leaf("a.example.com");
    renewer.save(&kept(&acme.directory, &first)).unwrap();
    assert_eq!(served_leaf(&config).as_ref(), Some(first.cert.der()));
    let next = kept(&acme.directory, &leaf("a.example.com"));
    std::fs::write(
        renewer.dir().join("certificate.partial"),
        &next[..next.len() / 2],
    )
    .unwrap();
    assert_eq!(
        served_leaf(&config).as_ref(),
        Some(first.cert.der()),
        "an interrupted save replaced the kept certificate"
    );
    renewer.save(&next).unwrap();
    assert_ne!(
        served_leaf(&config).as_ref(),
        Some(first.cert.der()),
        "a save after an interrupted one did not land"
    );
}

#[test]
fn a_certificate_kept_for_another_directory_is_not_served() {
    let tmp = tempfile::tempdir().unwrap();
    let acme = Acme {
        identifiers: vec![AcmeIdentifier::Dns("a.example.com".into())],
        state: tmp.path().into(),
        directory: "https://acme.example.com/production/directory"
            .parse()
            .unwrap(),
    };
    let renewer = Renewer {
        acme: acme.clone(),
        ca_root: None,
    };
    renewer.prepare().unwrap();
    let staging = "https://acme.example.com/staging/directory"
        .parse()
        .unwrap();
    renewer
        .save(&kept(&staging, &leaf("a.example.com")))
        .unwrap();
    assert!(served_leaf(&config::Tls::Acme(acme)).is_none());
}

#[test]
fn separate_directory_paths_keep_separate_state() {
    let tmp = tempfile::tempdir().unwrap();
    let at = |url: &str| Renewer {
        acme: Acme {
            identifiers: vec![AcmeIdentifier::Dns("a.example.com".into())],
            state: tmp.path().into(),
            directory: url.parse().unwrap(),
        },
        ca_root: None,
    };
    assert_ne!(
        at("https://acme.example.com/staging/directory").dir(),
        at("https://acme.example.com/production/directory").dir(),
        "distinct ACME endpoints share one account and certificate location"
    );
}

#[tokio::test]
async fn incomplete_chain_does_not_replace_last_good_chain() {
    let tmp = tempfile::tempdir().unwrap();
    let cert_path = tmp.path().join("cert.pem");
    let key_path = tmp.path().join("key.pem");
    let ca = |name: &str| {
        let mut params = rcgen::CertificateParams::default();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        params
    };
    let root = rcgen::CertifiedIssuer::self_signed(ca("root"), rcgen::KeyPair::generate().unwrap())
        .unwrap();
    let intermediate = rcgen::CertifiedIssuer::signed_by(
        ca("intermediate"),
        rcgen::KeyPair::generate().unwrap(),
        &root,
    )
    .unwrap();
    let leaf_key = rcgen::KeyPair::generate().unwrap();
    let node = rcgen::CertificateParams::new(vec!["localhost".into()])
        .unwrap()
        .signed_by(&leaf_key, &intermediate)
        .unwrap();
    let chain = node.pem() + &intermediate.pem();
    let key = leaf_key.serialize_pem();
    std::fs::write(&cert_path, &chain).unwrap();
    std::fs::write(&key_path, &key).unwrap();
    let tls = std::sync::Arc::new(
        Tls::new(&config::Tls::Files(config::CertificateFiles {
            certificate: cert_path.clone(),
            private_key: key_path.clone(),
        }))
        .unwrap(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_tls = tls.clone();
    tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, _) = listener.accept().await.unwrap();
            let _ = server_tls.accept(stream).await;
        }
    });
    let mut roots = rustls::RootCertStore::empty();
    roots.add(root.der().clone()).unwrap();
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    config.resumption = rustls::client::Resumption::disabled();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let connect = || async {
        connector
            .connect(
                "localhost".try_into().unwrap(),
                tokio::net::TcpStream::connect(address).await.unwrap(),
            )
            .await
    };
    assert!(
        connect().await.is_ok(),
        "complete certificate chain didn't verify"
    );
    let mut last = Some((chain.into_bytes(), key.into_bytes()));
    std::fs::write(&cert_path, node.pem()).unwrap();
    reload(
        &tls.certificates,
        &cert_path,
        &key_path,
        &mut last,
        &Metrics::default(),
    );
    let result = connect().await;
    assert!(
        result.is_ok(),
        "reload installed a leaf-only prefix of a previously valid full chain: {}",
        result.unwrap_err()
    );
}

#[tokio::test]
async fn retry_deadline_survives_restart_during_ca_outage() {
    let tmp = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let config = config::Tls::Acme(Acme {
        identifiers: vec![AcmeIdentifier::Dns("a.example.com".into())],
        state: tmp.path().into(),
        directory: format!("https://{address}/directory").parse().unwrap(),
    });
    let metrics = Arc::new(Metrics::default());
    let old = Tls::new(&config).unwrap();
    old.maintain(metrics.clone());
    let (ca_connection, _) = tokio::time::timeout(Duration::from_secs(3), listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(ca_connection);
    tokio::time::timeout(Duration::from_secs(3), async {
        while !metrics
            .render(None)
            .contains("superheavy_tls_certificate_failures_total 1")
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    drop(old);
    let restarted = Tls::new(&config).unwrap();
    restarted.maintain(Arc::new(Metrics::default()));
    assert!(
        tokio::time::timeout(Duration::from_millis(500), listener.accept())
            .await
            .is_err(),
        "an ordinary restart during the retry window opened a new connection to the unavailable CA"
    );
}
