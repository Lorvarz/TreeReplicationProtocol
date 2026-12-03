use serde::{Serialize, de::DeserializeOwned};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

pub const MAX_FRAME: usize = 16 * 1024;

fn invalid(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub async fn recv<T: DeserializeOwned>(stream: &mut TcpStream, limit: Duration) -> io::Result<T> {
    timeout(limit, recv_control(stream)).await?
}

pub(crate) async fn recv_control<T: DeserializeOwned>(stream: &mut TcpStream) -> io::Result<T> {
    let size = stream.read_u32().await? as usize;
    if size == 0 || size > MAX_FRAME {
        return Err(invalid("invalid frame length"));
    }
    let mut data = vec![0; size];
    stream.read_exact(&mut data).await?;
    serde_json::from_slice(&data).map_err(invalid)
}

pub async fn send<T: Serialize>(
    stream: &mut TcpStream,
    value: &T,
    limit: Duration,
) -> io::Result<()> {
    let data = serde_json::to_vec(value).map_err(invalid)?;
    if data.len() > MAX_FRAME {
        return Err(invalid("frame too large"));
    }
    let mut frame = Vec::with_capacity(4 + data.len());
    frame.extend_from_slice(&(data.len() as u32).to_be_bytes());
    frame.extend_from_slice(&data);
    timeout(limit, stream.write_all(&frame)).await?
}

pub async fn rpc<Q: Serialize, R: DeserializeOwned>(
    addr: SocketAddr,
    request: &Q,
    limit: Duration,
) -> io::Result<R> {
    timeout(limit, async {
        let mut stream = TcpStream::connect(addr).await?;
        send(&mut stream, request, limit).await?;
        recv(&mut stream, limit).await
    })
    .await?
}

pub(crate) async fn open_control<Q: Serialize>(
    addr: SocketAddr,
    request: &Q,
    limit: Duration,
) -> io::Result<TcpStream> {
    timeout(limit, async {
        let mut stream = TcpStream::connect(addr).await?;
        send(&mut stream, request, limit).await?;
        Ok(stream)
    })
    .await?
}

pub async fn notify<T: Serialize>(
    addr: SocketAddr,
    message: &T,
    limit: Duration,
) -> io::Result<()> {
    timeout(limit, async {
        let mut stream = TcpStream::connect(addr).await?;
        send(&mut stream, message, limit).await
    })
    .await?
}
