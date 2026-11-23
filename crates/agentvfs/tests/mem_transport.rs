#![cfg(feature = "mem")]
//! Real loopback HTTP through MemResource's production transport; synthetic payloads only.
use agentvfs::resources::MemResource;
use agentvfs::{Caller, Resource, VPath};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::time::Duration;

type TestResult = Result<(), Box<dyn std::error::Error>>;
fn server(
    responses: Vec<String>,
) -> std::io::Result<(
    String,
    std::thread::JoinHandle<std::io::Result<Vec<String>>>,
)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("http://{}", listener.local_addr()?);
    let handle = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for response in responses {
            let (mut stream, _) = listener.accept()?;
            stream.set_read_timeout(Some(Duration::from_secs(3)))?;
            let mut bytes = Vec::new();
            loop {
                let mut buf = [0; 1024];
                let n = stream.read(&mut buf)?;
                bytes.extend_from_slice(&buf[..n]);
                assert!(bytes.len() < 32768);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&bytes[..end]);
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (k, v) = line.split_once(':')?;
                            if k.eq_ignore_ascii_case("content-length") {
                                v.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        })
                        .unwrap_or(0);
                    if bytes.len() >= end + 4 + length {
                        break;
                    }
                }
                if n == 0 {
                    break;
                }
            }
            requests.push(String::from_utf8_lossy(&bytes).into_owned());
            stream.write_all(response.as_bytes())?;
        }
        Ok(requests)
    });
    Ok((url, handle))
}
fn response(body: &str) -> String {
    format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len())
}
#[tokio::test]
async fn native_transport_preserves_scope_and_bearer_and_reads_memory() -> TestResult {
    let (url, thread) = server(vec![
        response(r#"{"items":[{"ref_id":"fact-1","text":"fixture"}]}"#),
        response(r#"{"item":{"ref_id":"fact-1","text":"fixture"}}"#),
    ])?;
    let resource = MemResource::new(url);
    let caller = Caller {
        token: Some("synthetic-fixture-bearer".into()),
        ..Caller::default()
    };
    let entries = resource
        .list(&VPath::new("/tenant/session/id/facts"), &caller)
        .await?;
    assert_eq!(entries[0].name, "fact-1.json");
    let data = resource
        .read(&VPath::new("/tenant/session/id/facts/fact-1.json"), &caller)
        .await?;
    assert!(String::from_utf8_lossy(&data).contains("fixture"));
    assert!(!resource.caps().write);
    let requests = thread
        .join()
        .map_err(|_| std::io::Error::other("fixture server panicked"))??;
    assert!(requests[0].starts_with("POST /list "));
    assert!(requests[1].starts_with("POST /get "));
    for request in requests {
        assert!(request
            .to_ascii_lowercase()
            .contains("authorization: bearer synthetic-fixture-bearer"));
        assert!(request.contains(r#""tenant":"tenant""#));
        assert!(request.contains(r#""kind":"session""#));
    }
    Ok(())
}
#[tokio::test]
async fn redirect_does_not_forward_bearer_or_expose_error_body() -> TestResult {
    let target = TcpListener::bind("127.0.0.1:0")?;
    target.set_nonblocking(true)?;
    let body = "PRIVATE_MEM_FIXTURE_CANARY";
    let reply = format!("HTTP/1.1 302 Found\r\nLocation: http://{}/stolen\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",target.local_addr()?,body.len());
    let (url, thread) = server(vec![reply])?;
    let resource = MemResource::new(url);
    let caller = Caller {
        token: Some("synthetic-fixture-bearer".into()),
        ..Caller::default()
    };
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        resource.read(&VPath::new("/tenant/session/id/facts/fact-1.json"), &caller),
    )
    .await?;
    let error = result.err().ok_or("redirect should fail")?.to_string();
    assert!(error.contains("302"));
    assert!(!error.contains(body));
    assert!(matches!(target.accept(),Err(e) if e.kind()==std::io::ErrorKind::WouldBlock));
    thread
        .join()
        .map_err(|_| std::io::Error::other("fixture server panicked"))??;
    Ok(())
}
