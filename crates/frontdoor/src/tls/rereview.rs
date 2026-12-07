use super::*;

fn local_config(path: &Path, address: std::net::SocketAddr) -> Acme {
    Acme {
        identifiers: vec![AcmeIdentifier::Dns("test.example.com".into())],
        state: path.to_owned(),
        directory: format!("https://{address}/directory").parse().unwrap(),
    }
}

#[tokio::test]
async fn no_ca_attempt_without_a_durable_retry_deadline() {
    let state = tempfile::tempdir().unwrap();
    let ca = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acme = local_config(state.path(), ca.local_addr().unwrap());
    let tls = Tls::new(&config::Tls::Acme(acme.clone())).unwrap();
    let state_dir = Renewer {
        acme,
        ca_root: None,
    }
    .dir();
    std::fs::create_dir(state_dir.join("attempts.json")).unwrap();
    tls.maintain(Arc::new(Metrics::default()));
    assert!(
        tokio::time::timeout(Duration::from_millis(600), ca.accept())
            .await
            .is_err(),
        "ACME made a CA connection after its attempt journal write failed"
    );
}

#[tokio::test]
async fn recent_success_still_delays_issuance_after_unsaved_certificate_restart() {
    let state = tempfile::tempdir().unwrap();
    let ca = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let acme = local_config(state.path(), ca.local_addr().unwrap());
    let renewer = Renewer {
        acme: acme.clone(),
        ca_root: None,
    };
    renewer.prepare().unwrap();
    let recorded = Attempts {
        issued_at: now(),
        ..Attempts::default()
    };
    renewer.keep_attempts(&recorded).unwrap();
    assert_eq!(renewer.attempts(), recorded);
    let restarted = Tls::new(&config::Tls::Acme(acme)).unwrap();
    assert!(restarted.certificates.current().is_none());
    restarted.maintain(Arc::new(Metrics::default()));
    assert!(
        tokio::time::timeout(Duration::from_millis(600), ca.accept())
            .await
            .is_err(),
        "restart attempted issuance immediately although it knows a cert was just issued"
    );
}
