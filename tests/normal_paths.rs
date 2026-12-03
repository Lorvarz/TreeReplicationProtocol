use std::{
    fs,
    net::{SocketAddr, TcpListener as StdListener},
    path::PathBuf,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{net::TcpListener, task::JoinHandle, time::timeout};
use tree_replication::{
    protocol::{Entry, Event, Key, Reply, Request},
    replica::Counter,
    server::Server,
    topology::Topology,
    wire,
};

const IO_TIMEOUT: Duration = Duration::from_secs(2);

struct Cluster {
    config: PathBuf,
    root: SocketAddr,
    leaf: SocketAddr,
    tasks: Vec<JoinHandle<()>>,
}

impl Cluster {
    async fn two_nodes() -> Self {
        let root = free_addr();
        let leaf = free_addr();
        let config = std::env::temp_dir().join(format!(
            "tree-replication-test-{}-{}.json",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let json = serde_json::json!({
            "fanout": 2,
            "rpc_timeout_ms": 100,
            "callback_wait_ms": 200,
            "attempts": 2,
            "read_hops": 8,
            "utd_spread": 0,
            "utd_notify_limit": 2,
            "read_fallback": 1,
            "nodes": [
                {"id":"root", "addr":root, "parent":null},
                {"id":"leaf", "addr":leaf, "parent":"root"}
            ]
        });
        fs::write(&config, serde_json::to_vec(&json).unwrap()).unwrap();
        let topology = Topology::load(&config).unwrap();
        let root_server =
            Server::new(topology, "root".into(), Box::new(Counter::default())).unwrap();
        let root_listener = root_server.bind().await.unwrap();
        let root_addr = root_listener.local_addr().unwrap();
        let topology = Topology::load(&config).unwrap();
        let leaf_server =
            Server::new(topology, "leaf".into(), Box::new(Counter::default())).unwrap();
        let leaf_listener = leaf_server.bind().await.unwrap();
        let leaf_addr = leaf_listener.local_addr().unwrap();
        let tasks = vec![
            tokio::spawn(async move {
                let _ = root_server.run(root_listener).await;
            }),
            tokio::spawn(async move {
                let _ = leaf_server.run(leaf_listener).await;
            }),
        ];
        Self {
            config,
            root: root_addr,
            leaf: leaf_addr,
            tasks,
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        let _ = fs::remove_file(&self.config);
    }
}

fn free_addr() -> SocketAddr {
    let listener = StdListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

async fn callback() -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

async fn next_event(listener: &TcpListener) -> Event {
    timeout(IO_TIMEOUT, async {
        let (mut stream, _) = listener.accept().await.unwrap();
        wire::recv(&mut stream, IO_TIMEOUT).await.unwrap()
    })
    .await
    .expect("callback event timed out")
}

async fn no_event(listener: &TcpListener) {
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "unexpected callback before contiguous state was available"
    );
}

fn key(client: &str, seq: u64) -> Key {
    Key {
        client: client.into(),
        seq,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn buffers_gap_then_applies_and_returns_results_in_order() {
    let cluster = Cluster::two_nodes().await;
    let (callback_listener, callback_addr) = callback().await;
    let second = Entry {
        state: 2,
        key: key("gap-client", 2),
        delta: 9,
    };
    let first = Entry {
        state: 1,
        key: key("gap-client", 1),
        delta: 7,
    };

    let ack = wire::rpc::<_, Reply>(
        cluster.leaf,
        &Request::Replicate {
            from: "root".into(),
            entry: second.clone(),
            callback: callback_addr,
        },
        IO_TIMEOUT,
    )
    .await
    .unwrap();
    assert!(
        matches!(ack, Reply::Ack),
        "out-of-order replication should be ACKed as buffered"
    );
    let not_ready = wire::rpc::<_, Reply>(
        cluster.leaf,
        &Request::FetchResult {
            entry: second.clone(),
        },
        IO_TIMEOUT,
    )
    .await
    .unwrap();
    assert!(matches!(not_ready, Reply::Error { code } if code == "not_ready"));
    no_event(&callback_listener).await;

    let ack = wire::rpc::<_, Reply>(
        cluster.leaf,
        &Request::Replicate {
            from: "root".into(),
            entry: first.clone(),
            callback: callback_addr,
        },
        IO_TIMEOUT,
    )
    .await
    .unwrap();
    assert!(matches!(ack, Reply::Ack));
    let first_result = next_event(&callback_listener).await;
    let second_result = next_event(&callback_listener).await;
    assert!(matches!(first_result, Event::ModifyResult { entry, value: 7, .. } if entry == first));
    assert!(
        matches!(second_result, Event::ModifyResult { entry, value: 16, .. } if entry == second)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn root_deduplicates_exact_key_and_rejects_payload_conflict() {
    let cluster = Cluster::two_nodes().await;
    let (callback_listener, callback_addr) = callback().await;
    let mutation = Request::Modify {
        key: key("dedup-client", 44),
        delta: 5,
        callback: callback_addr,
        hops: 2,
    };
    let first = wire::rpc::<_, Reply>(cluster.root, &mutation, IO_TIMEOUT)
        .await
        .unwrap();
    assert!(
        matches!(first, Reply::Ack | Reply::Assigned { .. }),
        "root may ACK pending assignment or return its published assignment"
    );
    let events = [
        next_event(&callback_listener).await,
        next_event(&callback_listener).await,
    ];
    assert!(events.iter().any(|event| matches!(
        event,
        Event::Assigned {
            entry: Entry {
                state: 1,
                delta: 5,
                ..
            },
            ..
        }
    )));
    assert!(events.iter().any(|event| matches!(
        event,
        Event::ModifyResult {
            entry: Entry {
                state: 1,
                delta: 5,
                ..
            },
            value: 5,
            ..
        }
    )));

    let replay = wire::rpc::<_, Reply>(cluster.root, &mutation, IO_TIMEOUT)
        .await
        .unwrap();
    assert!(matches!(
        replay,
        Reply::Assigned {
            entry: Entry {
                state: 1,
                delta: 5,
                ..
            },
            ..
        }
    ));
    let conflict = Request::Modify {
        key: key("dedup-client", 44),
        delta: 99,
        callback: callback_addr,
        hops: 2,
    };
    assert!(
        matches!(wire::rpc::<_, Reply>(cluster.root, &conflict, IO_TIMEOUT).await.unwrap(), Reply::Error { code } if code == "sequence_conflict")
    );
    no_event(&callback_listener).await;

    let fetched = wire::rpc::<_, Reply>(
        cluster.leaf,
        &Request::FetchResult {
            entry: Entry {
                state: 1,
                key: key("dedup-client", 44),
                delta: 5,
            },
        },
        IO_TIMEOUT,
    )
    .await
    .unwrap();
    assert!(matches!(fetched, Reply::ModifyResult { value: 5, .. }));
}
