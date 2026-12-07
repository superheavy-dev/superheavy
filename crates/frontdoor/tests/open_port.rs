use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use superheavy_frontdoor::FrontDoor;
use superheavy_frontdoor::config::Config;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn full_sweep() -> bool {
    std::env::var_os("SUPERHEAVY_FULL_SWEEP").is_some()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnecting_refused_sockets_and_partial_hellos_do_not_starve_allowed_clients() {
    if !full_sweep() {
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    std::fs::write(dir.path().join("door.pem"), certified.cert.pem()).unwrap();
    std::fs::write(
        dir.path().join("door.key"),
        certified.signing_key.serialize_pem(),
    )
    .unwrap();
    let config = dir.path().join("door.toml");
    std::fs::write(&config, "listen = \"[::]:0\"\nsnowflake = \"http://127.0.0.1:9\"\naudit_log = \"audit.jsonl\"\n[clients]\nallow = [\"127.0.0.1/32\"]\n[tls]\ncertificate = \"door.pem\"\nprivate_key = \"door.key\"\n").unwrap();
    let door = FrontDoor::bind(Config::load(&config).unwrap())
        .await
        .unwrap();
    let port = door.local_addr().port();
    tokio::spawn(door.serve());
    let allowed = SocketAddr::from(([127, 0, 0, 1], port));
    let refused = SocketAddr::from((std::net::Ipv6Addr::LOCALHOST, port));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(certified.cert.der().clone()).unwrap();
    let c = tokio_rustls::TlsConnector::from(Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    ));
    let mut attackers = Vec::new();
    for i in 0..1100 {
        attackers.push(tokio::spawn(async move {
            loop {
                if let Ok(mut s) = TcpStream::connect(refused).await {
                    if i % 2 == 0 {
                        let _ = s.write_all(&[0x16, 0x03, 0x01]).await;
                    }
                    let mut buf = [0u8; 64];
                    while let Ok(1..) = s.read(&mut buf).await {}
                } else {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }));
    }
    tokio::time::sleep(Duration::from_secs(2)).await;
    let start = Instant::now();
    let (mut ok, mut starved, mut worst) = (0, 0, Duration::ZERO);
    let mut errors: Vec<String> = Vec::new();
    while start.elapsed() < Duration::from_secs(30) {
        let t = Instant::now();
        let r = tokio::time::timeout(Duration::from_secs(2), async {
            let tcp = TcpStream::connect(allowed)
                .await
                .map_err(|e| std::io::Error::new(e.kind(), format!("tcp connect: {e}")))?;
            c.connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                tcp,
            )
            .await
            .map_err(|e| std::io::Error::new(e.kind(), format!("tls: {e}")))
        })
        .await;
        match r {
            Ok(Ok(_)) => {
                ok += 1;
                worst = worst.max(t.elapsed());
            }
            Ok(Err(e)) => {
                starved += 1;
                errors.push(format!("{:?}: {e}", e.kind()));
            }
            Err(_) => {
                starved += 1;
                errors.push("timeout 2 s".into());
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    for a in attackers {
        a.abort();
    }
    let timeouts = errors.iter().filter(|e| e.starts_with("timeout")).count();
    assert!(
        ok > 0 && timeouts == 0,
        "{ok} handshakes, the slowest {worst:?}, {starved} failed: {errors:?}"
    );
}
