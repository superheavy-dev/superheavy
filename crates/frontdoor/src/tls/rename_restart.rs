use super::*;

#[tokio::test]
async fn restart_honors_recent_issuance_for_new_names_when_the_old_certificate_survives() {
    let state = tempfile::tempdir().unwrap();
    let ca = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acme = Acme {
        identifiers: vec![AcmeIdentifier::Dns("new.example.com".into())],
        state: state.path().to_owned(),
        directory: format!("https://{}/directory", ca.local_addr().unwrap())
            .parse()
            .unwrap(),
    };
    let renewer = Renewer {
        acme: acme.clone(),
        ca_root: None,
    };
    renewer.prepare().unwrap();
    let old = rcgen::generate_simple_self_signed(vec!["old.example.com".into()]).unwrap();
    let bundle = KeptCertificate {
        directory: acme.directory.to_string(),
        chain: old.cert.pem(),
        private_key: old.signing_key.serialize_pem(),
    };
    renewer.save(&serde_json::to_vec(&bundle).unwrap()).unwrap();
    renewer
        .keep_attempts(&Attempts {
            issued_at: now(),
            ..Attempts::default()
        })
        .unwrap();
    let restarted = Tls::new(&config::Tls::Acme(acme)).unwrap();
    assert!(
        restarted
            .certificates
            .current()
            .unwrap()
            .answers("old.example.com")
    );
    restarted.maintain(Arc::new(Metrics::default()));
    assert!(
        tokio::time::timeout(Duration::from_millis(600), ca.accept())
            .await
            .is_err(),
        "the persisted success did not delay the next CA connection after a restart"
    );
}
