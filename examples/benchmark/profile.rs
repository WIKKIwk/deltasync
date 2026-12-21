//! Optional probes for the closed-loop soak. No production socket hooks.
use super::CLIENTS;
use axum::serve::Listener;
use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
    task::{Context, Poll},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
};

pub fn now_us() -> u64 {
    // Process-local Instants cannot be subtracted across server and driver.
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

pub struct Traced(pub TcpListener);
pub struct Socket {
    inner: TcpStream,
    hello_sent: bool,
    pending_delta: bool,
}

impl Listener for Traced {
    type Io = Socket;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Socket, SocketAddr) {
        let (inner, addr) = Listener::accept(&mut self.0).await;
        (
            Socket {
                inner,
                hello_sent: false,
                pending_delta: false,
            },
            addr,
        )
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

// This fixture flushes one unfragmented text frame per update per socket.
// A new round cannot start until all CLIENTS received the previous one.
static COUNT: AtomicUsize = AtomicUsize::new(0);
static PINGS: AtomicUsize = AtomicUsize::new(0);

fn delivered() {
    static FIRST: AtomicU64 = AtomicU64::new(u64::MAX);
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = now_us();
    FIRST.fetch_min(now, Relaxed);
    LAST.fetch_max(now, Relaxed);
    let n = COUNT.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
    if n.is_multiple_of(CLIENTS) {
        println!(
            "{} {} {} {}",
            n / CLIENTS,
            FIRST.swap(u64::MAX, Relaxed),
            LAST.swap(0, Relaxed),
            PINGS.swap(0, Relaxed)
        );
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, dst)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = std::task::ready!(Pin::new(&mut self.inner).poll_write(cx, data))?;
        if written > 0 && !self.pending_delta {
            match data[0] {
                0x81 => {
                    self.pending_delta = self.hello_sent;
                    self.hello_sent = true;
                }
                0x89 => {
                    PINGS.fetch_add(1, Relaxed);
                }
                _ => {}
            }
        }
        if self.pending_delta && written == data.len() {
            delivered();
            self.pending_delta = false;
        }
        Poll::Ready(Ok(written))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn snapshot_and_control_writes_do_not_start_a_delivery() {
        let mut listener = Traced(TcpListener::bind("127.0.0.1:0").await.unwrap());
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (mut socket, _) = listener.accept().await;
        for frame in [
            &b"HTTP"[..],
            &[0x81, 2, 123, 125],
            &[0x89, 0],
            &[0x81, 2, 91, 93],
        ] {
            socket.write_all(frame).await.unwrap();
            let mut buf = vec![0; frame.len()];
            peer.read_exact(&mut buf).await.unwrap();
            assert_eq!(buf, frame);
            assert!(!socket.pending_delta);
        }
        assert_eq!(COUNT.load(Relaxed), 1);
        assert_eq!(PINGS.load(Relaxed), 1);
    }
}
