use std::time::Duration;

use alakir_core::types::HealthCheck;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

/// Run a single async TCP or HTTP GET health probe against `host:port`.
pub async fn probe_health(
    host: &str,
    port: u16,
    check: Option<&HealthCheck>,
    timeout: Duration,
) -> Result<(), String> {
    let Some(check) = check else {
        return Ok(());
    };

    let addr = format!("{host}:{port}");
    match check {
        HealthCheck::Tcp => {
            tokio::time::timeout(timeout, TcpStream::connect(&addr))
                .await
                .map_err(|_| format!("tcp probe timeout to {addr}"))?
                .map_err(|e| format!("tcp probe error to {addr}: {e}"))?;
            Ok(())
        }
        HealthCheck::HttpGet { path } => {
            let fut = async {
                let mut stream = TcpStream::connect(&addr)
                    .await
                    .map_err(|e| format!("http connect {addr}: {e}"))?;
                let req = format!(
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
                );
                stream
                    .write_all(req.as_bytes())
                    .await
                    .map_err(|e| format!("http write: {e}"))?;

                let mut reader = BufReader::new(stream);
                let mut status_line = String::new();
                reader
                    .read_line(&mut status_line)
                    .await
                    .map_err(|e| format!("http read: {e}"))?;

                let status_code = status_line
                    .split_whitespace()
                    .nth(1)
                    .and_then(|s| s.parse::<u16>().ok())
                    .ok_or_else(|| format!("malformed http status: {}", status_line.trim()))?;

                if (200..300).contains(&status_code) {
                    Ok(())
                } else {
                    Err(format!("unhealthy http status {status_code}"))
                }
            };

            tokio::time::timeout(timeout, fut)
                .await
                .map_err(|_| format!("http probe timeout to {addr}{path}"))?
        }
    }
}
