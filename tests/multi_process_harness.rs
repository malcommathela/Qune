//! Deterministic three-broker multi-process harness (#33).
//! Spawns independent qune processes (separate storage roots, real TCP),
//! drives them via the v2 protocol, kills/restarts them, and partitions
#![allow(clippy::needless_range_loop)]
//! via firewall-free Raft RPC blocking at the OS level is not assumed:
//! partitions are simulated by process stop + minority submit attempts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_root(name: &str) -> PathBuf {
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let root = std::env::temp_dir().join(format!("qune-mp-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let _ = std::fs::create_dir_all(&root);
    root
}

async fn free_addr() -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap();
    drop(l);
    a.to_string()
}

/// TCP proxy in front of a broker's Raft RPC listener. Framing-aware:
/// reads one length-prefixed RPC frame per client connection (matching
/// TcpPeer, which opens a new connection per RPC), forwards it to the
/// broker, relays the single response. When blocked, frames are held
/// (process alive, network-isolated); when dropping, frames are
/// discarded and the connection closed. Held frames can be replayed
/// late (stale-delivery path) after healing.
pub struct PartitionProxy {
    pub listen_addr: String,
    target: String,
    blocked: std::sync::Arc<std::sync::atomic::AtomicBool>,
    drop_frames: std::sync::Arc<std::sync::atomic::AtomicBool>,
    held: std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
}

impl PartitionProxy {
    pub async fn start(target: &str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let listen_addr = listener.local_addr().unwrap().to_string();
        let blocked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let drop_frames = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let held: std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (b2, d2, h2, t2) = (
            blocked.clone(),
            drop_frames.clone(),
            held.clone(),
            target.to_string(),
        );
        tokio::spawn(async move {
            loop {
                let (mut inbound, _) = match listener.accept().await {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                let _ = inbound.set_nodelay(true);
                let (b3, d3, h3, t3) = (b2.clone(), d2.clone(), h2.clone(), t2.clone());
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                    loop {
                        let mut len_buf = [0u8; 4];
                        let mut filled = 0usize;
                        while filled < 4 {
                            match inbound.read(&mut len_buf[filled..4]).await {
                                Ok(0) => return,
                                Ok(n) => filled += n,
                                Err(_) => return,
                            }
                        }
                        let len = u32::from_be_bytes(len_buf) as usize;
                        if len > (64 << 20) {
                            return;
                        }
                        let mut body = vec![0u8; len];
                        let mut got = 0usize;
                        while got < len {
                            match inbound.read(&mut body[got..]).await {
                                Ok(0) => return,
                                Ok(n) => got += n,
                                Err(_) => return,
                            }
                        }
                        if d3.load(std::sync::atomic::Ordering::SeqCst) {
                            continue;
                        }
                        if b3.load(std::sync::atomic::Ordering::SeqCst) {
                            h3.lock().unwrap().push(body);
                            continue;
                        }
                        let mut out = match tokio::net::TcpStream::connect(&t3).await {
                            Ok(s) => s,
                            Err(_) => continue,
                        };
                        let _ = out.set_nodelay(true);
                        let mut frame = Vec::with_capacity(4 + body.len());
                        frame.extend_from_slice(&len_buf);
                        frame.extend_from_slice(&body);
                        if out.write_all(&frame).await.is_err() {
                            continue;
                        }
                        let mut rlen = [0u8; 4];
                        if out.read_exact(&mut rlen).await.is_err() {
                            continue;
                        }
                        let rlen_n = u32::from_be_bytes(rlen) as usize;
                        if rlen_n > (64 << 20) {
                            return;
                        }
                        let mut rbody = vec![0u8; rlen_n];
                        if out.read_exact(&mut rbody).await.is_err() {
                            continue;
                        }
                        if inbound.write_all(&rlen).await.is_err() {
                            return;
                        }
                        if inbound.write_all(&rbody).await.is_err() {
                            return;
                        }
                        let _ = inbound.flush().await;
                    }
                });
            }
        });
        Self {
            listen_addr,
            target: target.to_string(),
            blocked,
            drop_frames,
            held,
        }
    }
    pub fn set_blocked(&self, v: bool) {
        self.blocked.store(v, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn set_drop(&self, v: bool) {
        self.drop_frames
            .store(v, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn held_count(&self) -> usize {
        self.held.lock().unwrap().len()
    }
    pub async fn replay_held(&self) -> usize {
        let frames: Vec<Vec<u8>> = {
            let mut h = self.held.lock().unwrap();
            std::mem::take(&mut *h)
        };
        let n = frames.len();
        for body in frames {
            if let Ok(mut out) = tokio::net::TcpStream::connect(&self.target).await {
                use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
                let _ = out.write_all(&(body.len() as u32).to_be_bytes()).await;
                let _ = out.write_all(&body).await;
                let _ = out.flush().await;
                let mut buf = vec![0u8; 65536];
                let _ =
                    tokio::time::timeout(std::time::Duration::from_millis(500), out.read(&mut buf))
                        .await;
            }
        }
        n
    }
    pub fn target(&self) -> &str {
        &self.target
    }
}
pub struct Broker {
    pub extra_env: Vec<(String, String)>,
    pub rpc_bind: Option<String>,
    pub id: u64,
    pub client_addr: String,
    pub rpc_addr: String,
    pub root: PathBuf,
    pub child: Option<Child>,
}

impl Broker {
    pub fn kill(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
    pub fn alive(&self) -> bool {
        self.child.as_ref().is_some_and(|c| {
            // poll via try_wait is &mut; approximate with child presence
            let _ = c;
            true
        })
    }
}

pub struct Harness {
    pub proxies: Vec<Option<PartitionProxy>>,
    pub brokers: Vec<Broker>,
    pub peers_spec: String,
    pub node_specs: Vec<String>,
    bin: PathBuf,
}

/// All proxies that carry traffic between node `idx` and every peer,
/// in both directions. Returned by `start_proxied` as `egress[idx]`:
/// proxy `egress[src][dst]` is what node `src` dials to reach node
/// `dst` (its target is dst's real RPC listener). To isolate node X,
/// block X's ingress proxy (`ingress[X]`, peers->X) AND every
/// `egress[X][peer]` (X->peer).
pub type EgressMap = Vec<Vec<Option<PartitionProxy>>>;

impl Harness {
    pub async fn start_proxied(n: usize) -> (Self, Vec<PartitionProxy>, EgressMap) {
        Self::start_proxied_with_env(n, &[]).await
    }

    pub async fn start_proxied_with_env(
        n: usize,
        extra_env: &[(&str, &str)],
    ) -> (Self, Vec<PartitionProxy>, EgressMap) {
        let extra_env: Vec<(String, String)> = extra_env
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let bin = std::env::var("QUNE_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                let mut p = std::env::current_exe().unwrap();
                for _ in 0..5 {
                    p.pop();
                }
                p.join(if cfg!(windows) { "qune.exe" } else { "qune" })
            });
        assert!(
            bin.exists(),
            "qune binary not found at {bin:?}; run cargo build first"
        );
        let mut real_rpcs: BTreeMap<u64, String> = BTreeMap::new();
        for i in 0..n {
            real_rpcs.insert(i as u64 + 1, free_addr().await);
        }
        // Ingress proxy per destination node (peers -> node).
        let mut ingress: Vec<PartitionProxy> = Vec::new();
        for id in 1..=n as u64 {
            ingress.push(PartitionProxy::start(&real_rpcs[&id]).await);
        }
        // Egress proxy per (src -> dst) pair. `peers_spec` is global
        // (every node parses the same spec), so a single shared spec
        // cannot express per-src dial addresses. Instead each node's
        // peers map is identical (ingress addrs) EXCEPT we cannot vary
        // it per node with one spec... so we use per-node specs:
        // node src dials egress[src][dst] listen, which targets dst's
        // ingress proxy listen (two hops: egress -> ingress -> real).
        // Blocking egress[X][peer] cuts X->peer; blocking ingress[X]
        // cuts peer->X. Together they fully isolate X.
        let mut egress: EgressMap = (0..n).map(|_| (0..n).map(|_| None).collect()).collect();
        let mut specs: Vec<String> = Vec::new();
        for src in 0..n {
            let mut parts: Vec<String> = Vec::new();
            for dst in 0..n {
                let id = dst as u64 + 1;
                if dst == src {
                    parts.push(format!("{id}={}", ingress[dst].listen_addr));
                } else {
                    let p = PartitionProxy::start(&ingress[dst].listen_addr).await;
                    parts.push(format!("{id}={}", p.listen_addr));
                    egress[src][dst] = Some(p);
                }
            }
            specs.push(parts.join(","));
        }
        let peers_spec = specs[0].clone();
        let mut brokers = Vec::new();
        for i in 0..n {
            let id = i as u64 + 1;
            let client = free_addr().await;
            let root = temp_root(&format!("node{id}"));
            let mut b = Broker {
                id,
                extra_env: extra_env.to_vec(),
                client_addr: client.clone(),
                rpc_addr: real_rpcs[&id].clone(),
                root,
                child: None,
                rpc_bind: Some(real_rpcs[&id].clone()),
            };
            b.spawn(&bin, &specs[i], i == 0);
            brokers.push(b);
        }
        let mut h = Harness {
            brokers,
            peers_spec,
            node_specs: specs,
            bin,
            proxies: (0..n).map(|_| None).collect(),
        };
        h.wait_ready().await;
        (h, ingress, egress)
    }

    pub async fn start(n: usize) -> Self {
        let bin = std::env::var("QUNE_BIN")
            .map(PathBuf::from)
            .unwrap_or_else(|_| {
                // cargo test builds the binary beside the test exe in target/debug
                // Walk up from target/debug/build/qune/<hash>/test.exe to target/debug/qune
                let mut p = std::env::current_exe().unwrap();
                for _ in 0..5 {
                    p.pop();
                }
                p.join(if cfg!(windows) { "qune.exe" } else { "qune" })
            });
        assert!(
            bin.exists(),
            "qune binary not found at {bin:?}; run cargo build first"
        );
        let mut brokers = Vec::new();
        let mut peers: BTreeMap<u64, String> = BTreeMap::new();
        for i in 0..n {
            let rpc = free_addr().await;
            peers.insert(i as u64 + 1, rpc);
        }
        let peers_spec: String = peers
            .iter()
            .map(|(id, a)| format!("{id}={a}"))
            .collect::<Vec<_>>()
            .join(",");
        for i in 0..n {
            let id = i as u64 + 1;
            let client = free_addr().await;
            let root = temp_root(&format!("node{id}"));
            let mut b = Broker {
                id,
                extra_env: Vec::new(),
                client_addr: client.clone(),
                rpc_addr: peers[&id].clone(),
                root,
                child: None,
                rpc_bind: None,
            };
            b.spawn(&bin, &peers_spec, i == 0);
            brokers.push(b);
        }
        let node_specs = vec![peers_spec.clone(); n];
        let mut h = Harness {
            brokers,
            peers_spec,
            node_specs,
            bin,
            proxies: (0..n).map(|_| None).collect(),
        };
        h.wait_ready().await;
        h
    }

    async fn wait_ready(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let mut ok = 0;
            for b in &self.brokers {
                if tokio::net::TcpStream::connect(&b.client_addr).await.is_ok() {
                    // Probe by connecting (server accepts); count only if process spawned
                    ok += 1;
                }
            }
            if ok >= 1 {
                // At least leader election needs time; give grace via wait_leader poll in tests
                break;
            }
            assert!(Instant::now() < deadline, "brokers did not start");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    pub fn restart(&mut self, idx: usize) {
        let bin = self.bin.clone();
        let spec = self.node_specs[idx].clone();
        let b = &mut self.brokers[idx];
        b.kill();
        b.spawn(&bin, &spec, false);
    }

    pub fn shutdown_all(&mut self) {
        for b in &mut self.brokers {
            b.kill();
        }
    }
    pub fn cleanup(&self) {
        for b in &self.brokers {
            let _ = std::fs::remove_dir_all(&b.root);
        }
    }
}

/// Block every proxy carrying traffic to/from node `idx` (both
/// directions), isolating the process while it stays alive.
pub fn isolate(ingress: &[PartitionProxy], egress: &EgressMap, idx: usize) {
    ingress[idx].set_blocked(true);
    for p in egress[idx].iter().flatten() {
        p.set_blocked(true);
    }
    // Traffic TO idx also arrives via other nodes' egress proxies into
    // this node's ingress, and traffic FROM idx via idx's egress. The
    // reverse direction (other -> idx heartbeats/votes from the peer)
    // is cut at idx ingress above. Also cut peers' egress->idx so a
    // peer leader cannot keep idx's election timer fed via held frames
    // replayed later with fresh-looking connections.
    for (src, row) in egress.iter().enumerate() {
        if src == idx {
            continue;
        }
        if let Some(p) = &row[idx] {
            p.set_blocked(true);
        }
    }
}

/// Undo `isolate`: unblock all proxies touching node `idx`, then
/// replay frames held by the isolated node's ingress proxy (late
/// delivery of stale RPCs).
pub async fn heal(ingress: &[PartitionProxy], egress: &EgressMap, idx: usize) -> usize {
    ingress[idx].set_blocked(false);
    for p in egress[idx].iter().flatten() {
        p.set_blocked(false);
    }
    for (src, row) in egress.iter().enumerate() {
        if src == idx {
            continue;
        }
        if let Some(p) = &row[idx] {
            p.set_blocked(false);
        }
    }
    ingress[idx].replay_held().await
}

impl Broker {
    fn spawn(&mut self, bin: &Path, peers_spec: &str, initialize: bool) {
        let child = Command::new(bin)
            .arg(&self.client_addr)
            .arg(&self.root)
            .env("QUNE_CLUSTER_NODE_ID", self.id.to_string())
            .env("QUNE_CLUSTER_PEERS", peers_spec)
            .env(
                "QUNE_CLUSTER_INITIALIZE",
                if initialize { "1" } else { "0" },
            )
            .env("QUNE_CONSUMER_ACK_TIMEOUT_MS", "5000")
            .envs(self.extra_env.iter().map(|(k, v)| (k.as_str(), v.as_str())))
            .env(
                "QUNE_CLUSTER_RPC_ADDR",
                self.rpc_bind.clone().unwrap_or_default(),
            )
            .stdout(
                std::fs::File::create(self.root.join("broker.out"))
                    .map(Stdio::from)
                    .unwrap_or(Stdio::null()),
            )
            .stderr(
                std::fs::File::create(self.root.join("broker.err"))
                    .map(Stdio::from)
                    .unwrap_or(Stdio::null()),
            )
            .spawn()
            .expect("spawn broker");
        self.child = Some(child);
    }
}
