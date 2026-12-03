use super::{
    Directory, Id,
    digest::{Digest, commitment},
};
use crate::wire;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{
    collections::BTreeMap,
    hash::{BuildHasher, RandomState},
    io,
    net::SocketAddr,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

pub(super) const MAX_BODY: usize = 8 * 1024 * 1024;
const CHUNK: usize = wire::MAX_FRAME - 8;
pub(super) type Birth = [u64; 2];

pub(super) fn birth() -> Birth {
    let rng = RandomState::new();
    [rng.hash_one(0_u8), rng.hash_one(1_u8)]
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Peer {
    pub id: Id,
    pub boot: Birth,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Header {
    pub config: Digest,
    pub from: Option<Peer>,
    pub to: Id,
    pub recipient: Option<Birth>,
    pub session: Birth,
    pub serial: u64,
    pub size: u32,
    pub body: Digest,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum Incoming {
    Call(Header),
    Verify(Header),
}

#[derive(Serialize, Deserialize)]
struct Answer {
    request: Digest,
    peer: Peer,
    size: u32,
    body: Digest,
}

fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid split protocol envelope",
    )
}
fn encode(value: &impl Serialize) -> io::Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(io::Error::other)?;
    if bytes.is_empty() || bytes.len() > MAX_BODY {
        return Err(invalid());
    }
    Ok(bytes)
}
fn body_id(bytes: &[u8]) -> Digest {
    super::digest::transfer(bytes)
}

async fn write_body(stream: &mut TcpStream, bytes: &[u8]) -> io::Result<()> {
    for (i, chunk) in bytes.chunks(CHUNK).enumerate() {
        stream.write_u32((i * CHUNK) as u32).await?;
        stream.write_u32(chunk.len() as u32).await?;
        stream.write_all(chunk).await?;
    }
    stream.write_u32(bytes.len() as u32).await?;
    stream.write_u32(0).await
}

async fn read_body<T: DeserializeOwned>(
    stream: &mut TcpStream,
    size: u32,
    digest: Digest,
) -> io::Result<T> {
    let size = size as usize;
    if size == 0 || size > MAX_BODY {
        return Err(invalid());
    }
    let mut bytes = Vec::with_capacity(size);
    loop {
        let offset = stream.read_u32().await? as usize;
        let len = stream.read_u32().await? as usize;
        if offset != bytes.len() || len != CHUNK.min(size - offset) {
            return Err(invalid());
        }
        if len == 0 {
            break;
        }
        bytes.resize(offset + len, 0);
        stream.read_exact(&mut bytes[offset..]).await?;
    }
    if body_id(&bytes) != digest {
        return Err(invalid());
    }
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

struct InFlight<'a>(&'a Mutex<BTreeMap<u64, Header>>, u64);
impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.lock().unwrap().remove(&self.1);
    }
}

pub(super) struct Link {
    session: Birth,
    counter: AtomicU64,
    flights: Mutex<BTreeMap<u64, Header>>,
}

impl Link {
    pub fn new() -> Self {
        Self {
            session: birth(),
            counter: AtomicU64::new(0),
            flights: Mutex::default(),
        }
    }

    pub async fn call<Q: Serialize, R: DeserializeOwned>(
        &self,
        dir: &Directory,
        from: Option<Peer>,
        to: Id,
        boot: Option<Birth>,
        request: &Q,
        limit: Duration,
    ) -> io::Result<(Peer, R)> {
        let addr = dir.node(to).ok_or_else(invalid)?.addr;
        let body = encode(request)?;
        let serial = self
            .counter
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| invalid())?;
        let header = Header {
            config: dir.config,
            from,
            to,
            recipient: boot,
            session: self.session,
            serial,
            size: body.len() as u32,
            body: body_id(&body),
        };
        let _flight = if from.is_some() {
            let mut flights = self.flights.lock().unwrap();
            if flights.len() >= 128 {
                return Err(invalid());
            }
            flights.insert(serial, header);
            Some(InFlight(&self.flights, serial))
        } else {
            None
        };
        timeout(limit, async {
            let mut stream = TcpStream::connect(addr).await?;
            wire::send(&mut stream, &Incoming::Call(header), limit).await?;
            write_body(&mut stream, &body).await?;
            let answer: Answer = wire::recv(&mut stream, limit).await?;
            if answer.request != commitment("exchange", &header)
                || answer.peer.id != to
                || boot.is_some_and(|b| b != answer.peer.boot)
            {
                return Err(invalid());
            }
            Ok((
                answer.peer,
                read_body(&mut stream, answer.size, answer.body).await?,
            ))
        })
        .await?
    }

    pub fn verified_outgoing(&self, header: Header, source: SocketAddr, dir: &Directory) -> bool {
        dir.node(header.to)
            .is_some_and(|n| n.addr.ip() == source.ip())
            && self.flights.lock().unwrap().get(&header.serial) == Some(&header)
    }

    pub async fn verify(header: Header, source: SocketAddr, dir: &Directory) -> bool {
        let Some(peer) = header.from else {
            return false;
        };
        let Some(node) = dir.node(peer.id).filter(|n| n.addr.ip() == source.ip()) else {
            return false;
        };
        matches!(
            wire::rpc(node.addr, &Incoming::Verify(header), dir.probe_limit()).await,
            Ok(true)
        )
    }

    pub async fn receive<T: DeserializeOwned>(
        stream: &mut TcpStream,
        header: Header,
        limit: Duration,
    ) -> io::Result<T> {
        timeout(limit, read_body(stream, header.size, header.body)).await?
    }

    pub async fn answer(
        stream: &mut TcpStream,
        header: Header,
        peer: Peer,
        reply: &impl Serialize,
        limit: Duration,
    ) -> io::Result<()> {
        let body = encode(reply)?;
        let answer = Answer {
            request: commitment("exchange", &header),
            peer,
            size: body.len() as u32,
            body: body_id(&body),
        };
        timeout(limit, async {
            wire::send(stream, &answer, limit).await?;
            write_body(stream, &body).await
        })
        .await?
    }
}
