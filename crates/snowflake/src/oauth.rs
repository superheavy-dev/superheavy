//! Browser sign-in through Snowflake's built-in `SNOWFLAKE$LOCAL_APPLICATION` OAuth integration:
//! the authorization code flow with PKCE and a loopback redirect. Every request goes to the
//! account's own host; the browser does the sign-in, including any single sign-on the account uses.

use base64::Engine as _;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::sql_api::{Error, account_host_url};

const CLIENT_ID: &str = "LOCAL_APPLICATION";
const MAX_REQUEST_BYTES: usize = 16 * 1024;

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
}

/// Signs in through the browser and returns an OAuth access token for ROLE. HOST replaces the
/// account's public host, as for a private endpoint. OPEN receives the authorization URL and is
/// expected to show it to the person, for example by opening a browser.
pub async fn sign_in_with_browser(
    account: &str,
    host: Option<&str>,
    role: &str,
    open: impl FnOnce(&str),
) -> Result<String, Error> {
    sign_in(&account_host_url(account, host)?, role, open).await
}

pub(crate) async fn sign_in(
    base_url: &str,
    role: &str,
    open: impl FnOnce(&str),
) -> Result<String, Error> {
    let listener = TcpListener::bind("127.0.0.1:0").await.map_err(io)?;
    let redirect_uri = format!(
        "http://127.0.0.1:{}/",
        listener.local_addr().map_err(io)?.port()
    );
    let verifier = format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    );
    let state = uuid::Uuid::new_v4().simple().to_string();
    let authorize = format!(
        "{base_url}/oauth/authorize?response_type=code&client_id={CLIENT_ID}&redirect_uri={}\
         &scope={}&state={state}&code_challenge={}&code_challenge_method=S256",
        encode(&redirect_uri),
        encode(&format!("session:role:{role}")),
        challenge(&verifier),
    );
    open(&authorize);

    let code = loop {
        let (mut stream, _) = listener.accept().await.map_err(io)?;
        let mut request = Vec::new();
        let mut buffer = [0u8; 2048];
        while !request.windows(4).any(|w| w == b"\r\n\r\n") && request.len() < MAX_REQUEST_BYTES {
            let n = stream.read(&mut buffer).await.map_err(io)?;
            if n == 0 {
                break;
            }
            request.extend_from_slice(&buffer[..n]);
        }
        let callback = callback(&String::from_utf8_lossy(&request), &state);
        let page = match &callback {
            Some(Ok(_)) => "Signed in. You can close this tab and return to the terminal.",
            Some(Err(_)) => "Sign-in failed. The terminal shows why.",
            None => "This is not the Snowflake sign-in this terminal is waiting for.",
        };
        let _ = stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: text/plain; charset=utf-8\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{page}",
                    page.len()
                )
                .as_bytes(),
            )
            .await;
        match callback {
            Some(result) => break result?,
            None => continue,
        }
    };

    let body = format!(
        "grant_type=authorization_code&code={}&redirect_uri={}&code_verifier={verifier}&client_id={CLIENT_ID}",
        encode(&code),
        encode(&redirect_uri),
    );
    let response = reqwest::Client::builder()
        .user_agent(concat!("superheavy/", env!("CARGO_PKG_VERSION")))
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .post(format!("{base_url}/oauth/token-request"))
        .header("content-type", "application/x-www-form-urlencoded")
        .body(body)
        .send()
        .await?;
    let status = response.status().as_u16();
    let text = response.text().await?;
    match serde_json::from_str::<TokenResponse>(&text) {
        Ok(token) if status == 200 => Ok(token.access_token),
        _ => Err(Error::Response { status, body: text }),
    }
}

/// The authorization code from the redirect request, an error the authorization server
/// reported, or None for any other request, such as a favicon or one without this sign-in's
/// state, which must not be able to cancel it.
fn callback(request: &str, state: &str) -> Option<Result<String, Error>> {
    let target = request.lines().next()?.split(' ').nth(1)?;
    let (path, query) = target.split_once('?')?;
    if path != "/" {
        return None;
    }
    let param = |name: &str| {
        query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .find(|(key, _)| *key == name)
            .map(|(_, value)| decode(value))
    };
    if param("state").as_deref() != Some(state) {
        return None;
    }
    if let Some(code) = param("code") {
        return Some(Ok(code));
    }
    Some(Err(Error::Response {
        status: 400,
        body: format!(
            "sign-in refused: {} {}",
            param("error").unwrap_or_default(),
            param("error_description").unwrap_or_default()
        ),
    }))
}

fn challenge(verifier: &str) -> String {
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

fn decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < bytes.len() => {
                match std::str::from_utf8(&bytes[i + 1..i + 3])
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
                {
                    Some(b) => {
                        out.push(b);
                        i += 2;
                    }
                    None => out.push(b'%'),
                }
            }
            b => out.push(b),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn io(e: std::io::Error) -> Error {
    Error::Response {
        status: 0,
        body: format!("browser sign-in: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_challenge_matches_rfc_7636() {
        assert_eq!(
            challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn values_round_trip_through_the_url_encoding() {
        for value in [
            "session:role:ANALYST",
            "http://127.0.0.1:5000/",
            "a b+c%d",
            "%zz%4",
        ] {
            assert_eq!(decode(&encode(value)), value);
        }
        assert_eq!(decode("%zz%4"), "%zz%4");
    }

    #[test]
    fn the_redirect_needs_the_matching_state() {
        let ok = callback("GET /?code=abc%2F1&state=s1 HTTP/1.1\r\n", "s1");
        assert_eq!(ok.map(|r| r.ok()), Some(Some("abc/1".into())));
        assert!(callback("GET /?code=abc&state=s2 HTTP/1.1", "s1").is_none());
        assert!(callback("GET /?error=access_denied&state=s2 HTTP/1.1", "s1").is_none());
        assert!(matches!(
            callback("GET /?error=access_denied&state=s1 HTTP/1.1", "s1"),
            Some(Err(_))
        ));
        assert!(callback("GET /favicon.ico HTTP/1.1", "s1").is_none());
    }

    #[tokio::test]
    async fn a_browser_sign_in_exchanges_the_code_with_the_verifier() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", server.local_addr().unwrap());
        let token_endpoint = tokio::spawn(async move {
            let (mut stream, _) = server.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let n = stream.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..n]);
                let text = String::from_utf8_lossy(&request);
                if let Some((head, body)) = text.split_once("\r\n\r\n") {
                    let length: usize = head
                        .lines()
                        .find_map(|l| {
                            l.to_ascii_lowercase()
                                .strip_prefix("content-length: ")
                                .map(|v| v.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        break;
                    }
                }
            }
            let reply = r#"{"access_token":"token-1","token_type":"Bearer"}"#;
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{reply}",
                        reply.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            String::from_utf8(request).unwrap()
        });

        let token = sign_in(&base_url, "ANALYST", |url| {
            let query = url.split_once('?').unwrap().1.to_string();
            let param = |name: &str| {
                query
                    .split('&')
                    .find_map(|p| p.strip_prefix(&format!("{name}=")))
                    .map(decode)
                    .unwrap()
            };
            assert!(url.starts_with(&format!("{base_url}/oauth/authorize?")));
            assert_eq!(param("client_id"), "LOCAL_APPLICATION");
            assert_eq!(param("scope"), "session:role:ANALYST");
            assert_eq!(param("code_challenge_method"), "S256");
            let redirect = param("redirect_uri");
            let state = param("state");
            std::thread::spawn(move || {
                use std::io::{Read, Write};
                let address = redirect
                    .trim_start_matches("http://")
                    .trim_end_matches('/')
                    .to_string();
                for decoy in [
                    "GET /favicon.ico HTTP/1.1\r\n\r\n".to_string(),
                    "GET /?code=forged&state=guess HTTP/1.1\r\n\r\n".to_string(),
                ] {
                    let mut stream = std::net::TcpStream::connect(&address).unwrap();
                    stream.write_all(decoy.as_bytes()).unwrap();
                    let _ = stream.read_to_end(&mut Vec::new());
                }
                let mut stream = std::net::TcpStream::connect(&address).unwrap();
                stream
                    .write_all(
                        format!("GET /?code=code-1&state={state} HTTP/1.1\r\n\r\n").as_bytes(),
                    )
                    .unwrap();
                let _ = stream.read_to_end(&mut Vec::new());
            });
        })
        .await
        .unwrap();

        assert_eq!(token, "token-1");
        let request = token_endpoint.await.unwrap();
        assert!(request.starts_with("POST /oauth/token-request "));
        let body = request.split_once("\r\n\r\n").unwrap().1;
        assert!(body.contains("grant_type=authorization_code"));
        assert!(body.contains("code=code-1"));
        assert!(body.contains("client_id=LOCAL_APPLICATION"));
        let verifier = body
            .split('&')
            .find_map(|p| p.strip_prefix("code_verifier="))
            .unwrap();
        assert_eq!(verifier.len(), 64);
    }
}
