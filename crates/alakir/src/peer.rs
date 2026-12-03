use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use alakir_core::do_shard::{ObjectKey, ShardCmd, ShardState};
use alakir_core::raft::RaftMsg;
use alakir_core::safekeeper::{SafekeeperCmd, WalHorizon};
use alakir_core::state::{ClusterState, Command};
use alakir_core::types::{BranchName, DbName, NodeId, NodeReport, ShardId};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ServerConfig};
use serde::{Deserialize, Serialize};
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use crate::tls::PEER_SERVER_NAME;

const MAX_FRAME_BYTES: usize = 128 * 1024 * 1024;
const INBOUND_IDLE_TIMEOUT: Duration = Duration::from_secs(15);
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
/// Magic prefix byte distinguishing CBOR-encoded `PeerFrame` payloads from legacy JSON (`'{'`).
const PEER_FRAME_CBOR_MAGIC: u8 = 0x01;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PeerFrame {
    Raft {
        from: NodeId,
        /// Advertised mTLS peer address of the sender so a lagging follower that has not yet
        /// applied `Command::AddNode(from)` can immediately send `AppendResp`/`VoteResp` back
        /// to a newly joined leader instead of deadlocking replication.
        #[serde(default)]
        from_addr: Option<String>,
        msg: Box<RaftMsg<Command, ClusterState>>,
    },
    Heartbeat {
        report: NodeReport,
    },
    ForwardCommand {
        cmd: Box<Command>,
    },
    /// Multi-Raft Safekeeper WAL replication RPC multiplexed over Alakir's mTLS peer mesh.
    SafekeeperRaft {
        db: DbName,
        branch: BranchName,
        from: NodeId,
        msg: Box<RaftMsg<SafekeeperCmd, WalHorizon>>,
    },
    /// Multi-Raft Durable Object storage shard replication RPC multiplexed over mTLS peer mesh.
    DoShardRaft {
        shard: ShardId,
        from: NodeId,
        msg: Box<RaftMsg<ShardCmd, ShardState>>,
    },
    /// Lightweight wake notification sent by a shard leader when offloading a DO step to a Worker.
    WakeDo {
        shard: ShardId,
        key: ObjectKey,
        fence_token: u64,
    },
}

#[derive(Clone)]
struct PeerHandle {
    addr: String,
    tx: mpsc::Sender<Vec<u8>>,
}

/// Non-blocking mTLS peer-to-peer transport for Raft RPCs, heartbeats, and forwarded commands.
///
/// Runs independently of WireGuard so a mesh misconfiguration can never brick Raft consensus.
#[derive(Clone)]
pub struct PeerTransport {
    client_cfg: Arc<ClientConfig>,
    shutdown_rx: watch::Receiver<bool>,
    peers: BTreeMap<NodeId, PeerHandle>,
}

impl PeerTransport {
    pub async fn bind(
        bind_addr: &str,
        server_cfg: Arc<ServerConfig>,
        client_cfg: Arc<ClientConfig>,
        inbound_tx: mpsc::Sender<PeerFrame>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> io::Result<(Self, SocketAddr)> {
        let listener = TcpListener::bind(bind_addr).await?;
        let local_addr = listener.local_addr()?;
        let acceptor = TlsAcceptor::from(server_cfg);

        let mut accept_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_shutdown.changed() => break,
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            continue;
                        };
                        let acceptor = acceptor.clone();
                        let tx = inbound_tx.clone();
                        let mut conn_shutdown = accept_shutdown.clone();
                        tokio::spawn(async move {
                            configure_peer_socket(&stream);
                            let Ok(Ok(mut tls)) =
                                tokio::time::timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream))
                                    .await
                            else {
                                return;
                            };
                            loop {
                                tokio::select! {
                                    _ = conn_shutdown.changed() => break,
                                    frame = tokio::time::timeout(INBOUND_IDLE_TIMEOUT, read_frame(&mut tls)) => {
                                        match frame {
                                            Ok(Ok(f)) => {
                                                if tx.send(f).await.is_err() {
                                                    break;
                                                }
                                            }
                                            Ok(Err(e)) => {
                                                if e.kind() == io::ErrorKind::InvalidData {
                                                    eprintln!("alakir: peer frame decode error: {e}");
                                                }
                                                break;
                                            }
                                            Err(_) => break,
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
            }
        });

        Ok((
            Self {
                client_cfg,
                shutdown_rx,
                peers: BTreeMap::new(),
            },
            local_addr,
        ))
    }

    /// Register or update a peer's mTLS TCP address.
    pub fn upsert_peer(&mut self, id: NodeId, addr: String) {
        if self.peers.get(&id).is_some_and(|p| p.addr == addr) {
            return;
        }
        let (tx, rx) = mpsc::channel::<Vec<u8>>(512);
        let client_cfg = self.client_cfg.clone();
        let shutdown_rx = self.shutdown_rx.clone();
        let target_addr = addr.clone();
        tokio::spawn(peer_writer_loop(target_addr, client_cfg, rx, shutdown_rx));
        self.peers.insert(id, PeerHandle { addr, tx });
    }

    pub fn remove_peer(&mut self, id: NodeId) {
        self.peers.remove(&id);
    }

    pub fn peer_ids(&self) -> Vec<NodeId> {
        self.peers.keys().copied().collect()
    }

    pub fn has_peer(&self, id: NodeId) -> bool {
        self.peers.contains_key(&id)
    }

    /// Non-blocking fire-and-forget send; drops on full queue or unknown peer (Raft retries).
    pub fn send(&self, to: NodeId, frame: &PeerFrame) {
        let Some(handle) = self.peers.get(&to) else {
            return;
        };
        let payload = match encode_peer_frame_cbor(frame) {
            Ok(p) => p,
            Err(e) => {
                eprintln!("alakir: peer frame encode error: {e}");
                return;
            }
        };
        let _ = handle.tx.try_send(payload);
    }
}

async fn peer_writer_loop(
    addr: String,
    client_cfg: Arc<ClientConfig>,
    mut rx: mpsc::Receiver<Vec<u8>>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let connector = TlsConnector::from(client_cfg);
    let mut conn: Option<tokio_rustls::client::TlsStream<TcpStream>> = None;

    loop {
        let payload = tokio::select! {
            _ = shutdown_rx.changed() => break,
            msg = rx.recv() => match msg {
                Some(p) => p,
                None => break,
            }
        };

        if conn.is_none() {
            conn = connect_peer(&addr, &connector).await;
            if conn.is_none() {
                // Drop stale queued frames while peer is unreachable so recovery sends fresh RPCs immediately.
                while rx.try_recv().is_ok() {}
                continue;
            }
        }
        if let Some(stream) = conn.as_mut()
            && write_frame_timeout(stream, &payload).await.is_err()
        {
            conn = None;
            // One immediate reconnect attempt so transient resets recover quickly.
            if let Some(mut fresh) = connect_peer(&addr, &connector).await
                && write_frame_timeout(&mut fresh, &payload).await.is_ok()
            {
                conn = Some(fresh);
            } else {
                while rx.try_recv().is_ok() {}
            }
        }
    }
}

fn configure_peer_socket(stream: &TcpStream) {
    let _ = stream.set_nodelay(true);
    let sock = SockRef::from(stream);
    let keepalive = TcpKeepalive::new()
        .with_time(Duration::from_secs(1))
        .with_interval(Duration::from_secs(1));
    let _ = sock.set_tcp_keepalive(&keepalive);
    #[cfg(target_os = "linux")]
    {
        // Fail unacked writes within 1.5s when a peer is power-cut or network-partitioned.
        let _ = sock.set_tcp_user_timeout(Some(Duration::from_millis(1500)));
    }
}

async fn write_frame_timeout<W: AsyncWriteExt + Unpin>(
    w: &mut W,
    payload: &[u8],
) -> io::Result<()> {
    // Keep failure detection snappy (500ms) for small Raft heartbeats while giving multi-MiB
    // WAL replication frames proportional time (up to 15s) to flush over TCP/TLS.
    let extra_ms = (payload.len() as u64 / (1024 * 1024)).saturating_mul(1_000);
    let timeout = Duration::from_millis(500u64.saturating_add(extra_ms).min(15_000));
    tokio::time::timeout(timeout, write_frame(w, payload))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "peer write timeout"))?
}

async fn connect_peer(
    addr: &str,
    connector: &TlsConnector,
) -> Option<tokio_rustls::client::TlsStream<TcpStream>> {
    let tcp = tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(addr))
        .await
        .ok()?
        .ok()?;
    configure_peer_socket(&tcp);
    let sni = ServerName::try_from(PEER_SERVER_NAME.to_string()).ok()?;
    tokio::time::timeout(Duration::from_millis(500), connector.connect(sni, tcp))
        .await
        .ok()?
        .ok()
}

async fn write_frame<W: AsyncWriteExt + Unpin>(w: &mut W, payload: &[u8]) -> io::Result<()> {
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "frame too large"))?;
    w.write_all(&len.to_be_bytes()).await?;
    w.write_all(payload).await?;
    w.flush().await
}

async fn read_frame<R: AsyncReadExt + Unpin>(r: &mut R) -> io::Result<PeerFrame> {
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("peer frame exceeds max size ({len} bytes)"),
        ));
    }
    let mut buf = vec![0u8; len];
    r.read_exact(&mut buf).await?;
    decode_peer_frame(&buf)
}

fn encode_peer_frame_cbor(frame: &PeerFrame) -> io::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(256);
    out.push(PEER_FRAME_CBOR_MAGIC);
    ciborium::into_writer(frame, &mut out)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(out)
}

fn decode_peer_frame(buf: &[u8]) -> io::Result<PeerFrame> {
    if let Some((&PEER_FRAME_CBOR_MAGIC, rest)) = buf.split_first() {
        ciborium::from_reader(rest).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    } else {
        serde_json::from_slice(buf).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }
}

#[cfg(test)]
mod frame_codec_tests {
    use super::*;

    #[test]
    fn peer_frame_decodes_both_json_and_cbor() {
        let frame = PeerFrame::WakeDo {
            shard: ShardId(3),
            key: ObjectKey::new("katarineko", "UserDO", "u1"),
            fence_token: 42,
        };
        let json_bytes = serde_json::to_vec(&frame).unwrap();
        assert_eq!(json_bytes[0], b'{');
        let from_json = decode_peer_frame(&json_bytes).unwrap();
        assert!(matches!(
            from_json,
            PeerFrame::WakeDo {
                shard: ShardId(3),
                fence_token: 42,
                ..
            }
        ));

        let cbor_bytes = encode_peer_frame_cbor(&frame).unwrap();
        assert_eq!(cbor_bytes[0], PEER_FRAME_CBOR_MAGIC);
        let from_cbor = decode_peer_frame(&cbor_bytes).unwrap();
        assert!(matches!(
            from_cbor,
            PeerFrame::WakeDo {
                shard: ShardId(3),
                fence_token: 42,
                ..
            }
        ));
    }
}
