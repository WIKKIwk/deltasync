//! Keep a full snapshot out of the persistent per-peer WebSocket write buffer.
use axum::{
    body::{Body, Bytes},
    extract::{
        FromRequestParts,
        ws::{Message, WebSocket, WebSocketUpgrade},
    },
    http::{HeaderValue, StatusCode, Version, header, request::Parts},
    response::Response,
};
use bytes::Buf;
use futures_util::{SinkExt, StreamExt};
use hyper::upgrade::{OnUpgrade, Upgraded};
use hyper_util::rt::TokioIo;
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{
        self as ws,
        handshake::derive_accept_key,
        protocol::{
            Role, WebSocketConfig,
            frame::{
                Frame, FrameHeader,
                coding::{Data, OpCode},
            },
        },
    },
};

pub(crate) const READ_BUFFER: usize = 160;
pub(crate) const INPUT_LIMIT: usize = 4096;
const DIRECT_WRITE: usize = 8192;

/// Axum extractor for custom authorization handlers. Pass it to the selected
/// feed's or window registry's `upgrade` after checking access. The built-in
/// routes already use this extractor.
pub struct DeltaUpgrade {
    validated: WebSocketUpgrade,
    io: OnUpgrade,
    key: Option<HeaderValue>,
}

impl<S: Send + Sync> FromRequestParts<S> for DeltaUpgrade {
    type Rejection = <WebSocketUpgrade as FromRequestParts<S>>::Rejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        // Axum consumes the extension while validating the request. Only
        // poll our handle, since the Axum socket hides the underlying I/O.
        let io = parts.extensions.get::<OnUpgrade>().cloned();
        let validated = WebSocketUpgrade::from_request_parts(parts, state).await?;
        let key = (parts.version <= Version::HTTP_11)
            .then(|| parts.headers[header::SEC_WEBSOCKET_KEY].clone());
        Ok(Self {
            validated,
            io: io.expect("Axum validated the upgrade"),
            key,
        })
    }
}

impl DeltaUpgrade {
    pub(crate) fn start<F, Fut>(self, protocol: Option<&'static str>, serve: F) -> Response
    where
        F: FnOnce(Transport) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let upgrade = self.validated.protocols(protocol);
        let selected = upgrade.selected_protocol().cloned();
        let mut response = Response::builder();
        if let Some(key) = self.key {
            response = response
                .status(StatusCode::SWITCHING_PROTOCOLS)
                .header(header::CONNECTION, "upgrade")
                .header(header::UPGRADE, "websocket")
                .header(
                    header::SEC_WEBSOCKET_ACCEPT,
                    derive_accept_key(key.as_bytes()),
                );
        }
        if let Some(value) = &selected {
            response = response.header(header::SEC_WEBSOCKET_PROTOCOL, value);
        }
        tokio::spawn(async move {
            let Ok(io) = self.io.await else { return };
            let config = WebSocketConfig::default()
                .read_buffer_size(READ_BUFFER)
                .max_frame_size(Some(INPUT_LIMIT))
                .max_message_size(Some(INPUT_LIMIT));
            let stream =
                WebSocketStream::from_raw_socket(TokioIo::new(io), Role::Server, Some(config))
                    .await;
            serve(Transport::Direct(stream, selected)).await;
        });
        response.body(Body::empty()).unwrap()
    }
}

pub(crate) enum Transport {
    Axum(WebSocket),
    Direct(WebSocketStream<TokioIo<Upgraded>>, Option<HeaderValue>),
}

impl Transport {
    pub fn protocol(&self) -> Option<&HeaderValue> {
        match self {
            Self::Axum(socket) => socket.protocol(),
            Self::Direct(_, name) => name.as_ref(),
        }
    }

    pub async fn recv(&mut self) -> Option<Result<Message, ()>> {
        let socket = match self {
            Self::Axum(socket) => return socket.recv().await.map(|r| r.map_err(|_| ())),
            Self::Direct(socket, _) => socket,
        };
        Some(match socket.next().await? {
            Ok(ws::Message::Text(text)) => Bytes::from(text)
                .try_into()
                .map(Message::Text)
                .map_err(|_| ()),
            Ok(ws::Message::Ping(bytes)) => Ok(Message::Ping(bytes)),
            Ok(ws::Message::Pong(bytes)) => Ok(Message::Pong(bytes)),
            _ => Err(()),
        })
    }

    pub async fn write(&mut self, msg: Message, queue: bool) -> Result<(), ()> {
        let socket = match self {
            Self::Axum(socket) => {
                return if queue {
                    socket.feed(msg).await
                } else {
                    socket.send(msg).await
                }
                .map_err(|_| ());
            }
            Self::Direct(socket, _) => socket,
        };
        let msg = match msg {
            Message::Text(text) if text.len() >= DIRECT_WRITE => {
                // A compact two-window resume can already have a queued ACK.
                // Also drain automatic pongs before touching the same stream.
                socket.flush().await.map_err(|_| ())?;
                return write_text(socket.get_mut(), &text).await.map_err(|_| ());
            }
            Message::Text(text) => ws::Message::Frame(Frame::message(
                Bytes::from(text),
                OpCode::Data(Data::Text),
                true,
            )),
            Message::Ping(bytes) => ws::Message::Ping(bytes),
            _ => return Err(()),
        };
        if queue {
            socket.feed(msg).await
        } else {
            socket.send(msg).await
        }
        .map_err(|_| ())
    }
}

// A single unmasked server frame. Borrow the payload until every byte is
// written. Any error or cancellation terminates the socket at the caller.
async fn write_text(io: &mut (impl AsyncWrite + Unpin), text: &str) -> std::io::Result<()> {
    let frame = FrameHeader {
        opcode: OpCode::Data(Data::Text),
        ..Default::default()
    };
    let mut header = [0u8; 10];
    let mut dst = header.as_mut_slice();
    frame
        .format(text.len() as u64, &mut dst)
        .map_err(std::io::Error::other)?;
    let len = 10 - dst.len();
    let mut data = header[..len].chain(text.as_bytes());
    io.write_all_buf(&mut data).await?;
    io.flush().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn partial_writes_preserve_a_single_frame_at_length_boundaries() {
        for length in [DIRECT_WRITE, 65535, 65536] {
            let text = "a".repeat(length);
            let (mut tx, mut rx) = tokio::io::duplex(257);
            let ((), bytes) = tokio::join!(
                async {
                    write_text(&mut tx, &text).await.unwrap();
                    tx.shutdown().await.unwrap();
                },
                async {
                    let mut bytes = Vec::new();
                    rx.read_to_end(&mut bytes).await.unwrap();
                    bytes
                }
            );
            let mut expected = Vec::new();
            Frame::message(text, OpCode::Data(Data::Text), true)
                .format(&mut expected)
                .unwrap();
            assert_eq!(bytes.len(), expected.len());
            assert!(bytes == expected);
        }
    }
}
