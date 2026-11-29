#![allow(dead_code)]
use std::{convert::Infallible, fmt::Display, pin::Pin, sync::Arc, task::Poll, time::Duration};

use bytes::{Buf, Bytes};
use http::Response;
use http_body::{Body, Frame};
use http_body_util::{BodyExt, Empty, Full, StreamBody, combinators::BoxBody};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::http_header::{EVENT_STREAM_MIME_TYPE, JSON_MIME_TYPE};
use crate::model::{
    ClientJsonRpcMessage, ErrorData, JsonRpcError, RequestId, ServerJsonRpcMessage,
};

pub type SessionId = Arc<str>;

pub fn session_id() -> SessionId {
    uuid::Uuid::new_v4().to_string().into()
}

pub const DEFAULT_AUTO_PING_INTERVAL: Duration = Duration::from_secs(15);

pub(crate) type BoxResponse = Response<BoxBody<Bytes, Infallible>>;

pub(crate) fn accepted_response() -> Response<BoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(http::StatusCode::ACCEPTED)
        .body(Empty::new().boxed())
        .expect("valid response")
}

pin_project_lite::pin_project! {
    struct SseResponseStream<S> {
        #[pin]
        inner: S,
        keep_alive: Option<(Pin<Box<tokio::time::Sleep>>, Duration)>,
        _drop_guard: DropGuard,
    }
}

impl<S: futures::Stream<Item = ServerSseMessage>> futures::Stream for SseResponseStream<S> {
    type Item = Result<Frame<Bytes>, Infallible>;

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        let this = self.project();
        let data = match this.inner.poll_next(cx) {
            Poll::Ready(Some(message)) => message.into_sse_bytes(),
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => {
                let Some((timer, _)) = this.keep_alive.as_mut() else {
                    return Poll::Pending;
                };
                std::task::ready!(timer.as_mut().poll(cx));
                Bytes::from_static(b":\n\n")
            }
        };

        if let Some((timer, interval)) = this.keep_alive {
            timer
                .as_mut()
                .reset(tokio::time::Instant::now() + *interval);
        }

        Poll::Ready(Some(Ok(Frame::data(data))))
    }
}

#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ServerSseMessage {
    /// The event ID for this message. When set, clients can use this ID
    /// with the `Last-Event-ID` header to resume the stream from this point.
    pub event_id: Option<String>,
    /// The JSON-RPC message content. Set to `None` for priming events.
    /// See [SEP-1699](https://github.com/modelcontextprotocol/modelcontextprotocol/issues/1699)
    pub message: Option<Arc<ServerJsonRpcMessage>>,
    /// The retry interval hint for clients. Clients should wait this duration
    /// before attempting to reconnect. This maps to the SSE `retry:` field.
    pub retry: Option<Duration>,
}

impl ServerSseMessage {
    fn into_sse_bytes(self) -> Bytes {
        let data = self
            .message
            .map(|msg| serde_json::to_string(msg.as_ref()).expect("valid message"));
        // A custom session manager can supply an ID. Omit an invalid ID so the
        // client can still receive the JSON-RPC message.
        let id = self.event_id.filter(|id| !id.contains(['\0', '\r', '\n']));
        let event = russe::Event::Message(russe::Message {
            data: data.unwrap_or_default().into(),
            id: id.map(Into::into),
            event: None,
            retry: self.retry,
        });

        event
            .into_bytestring()
            .expect("valid SSE fields")
            .into_bytes()
    }

    /// Create a message carrying a JSON-RPC response/notification with an event ID.
    pub fn new(event_id: impl Into<String>, message: ServerJsonRpcMessage) -> Self {
        Self {
            event_id: Some(event_id.into()),
            message: Some(Arc::new(message)),
            retry: None,
        }
    }

    /// Wrap a JSON-RPC message without an event ID or retry hint.
    pub fn from_message(message: ServerJsonRpcMessage) -> Self {
        Self {
            event_id: None,
            message: Some(Arc::new(message)),
            retry: None,
        }
    }

    /// Create a priming event that tells the client to reconnect after `retry`
    /// if the connection drops.
    /// See [SEP-1699](https://github.com/modelcontextprotocol/modelcontextprotocol/issues/1699).
    pub fn priming(event_id: impl Into<String>, retry: Duration) -> Self {
        Self {
            event_id: Some(event_id.into()),
            message: None,
            retry: Some(retry),
        }
    }

    /// Create a retry hint without changing the client's last event ID.
    pub fn retry(retry: Duration) -> Self {
        Self {
            event_id: None,
            message: None,
            retry: Some(retry),
        }
    }
}

pub(crate) fn sse_stream_response(
    stream: impl futures::Stream<Item = ServerSseMessage> + Send + Sync + 'static,
    keep_alive: Option<Duration>,
    ct: CancellationToken,
) -> Response<BoxBody<Bytes, Infallible>> {
    use futures::StreamExt;
    let stream = SseResponseStream {
        inner: stream.take_until(ct.clone().cancelled_owned()),
        keep_alive: keep_alive.map(|duration| (Box::pin(tokio::time::sleep(duration)), duration)),
        _drop_guard: ct.drop_guard(),
    };

    Response::builder()
        .status(http::StatusCode::OK)
        .header(http::header::CONTENT_TYPE, EVENT_STREAM_MIME_TYPE)
        .header(http::header::CACHE_CONTROL, "no-cache")
        .header("X-Accel-Buffering", "no")
        .body(BoxBody::new(StreamBody::new(stream)))
        .expect("valid response")
}

pub(crate) const fn internal_error_response<E: Display>(
    context: &str,
) -> impl FnOnce(E) -> Response<BoxBody<Bytes, Infallible>> {
    move |error| {
        tracing::error!("Internal server error when {context}: {error}");
        Response::builder()
            .status(http::StatusCode::INTERNAL_SERVER_ERROR)
            .body(
                Full::new(Bytes::from(format!(
                    "Encounter an error when {context}: {error}"
                )))
                .boxed(),
            )
            .expect("valid response")
    }
}

/// MCP spec: servers that require a session ID SHOULD respond to requests
/// without one (other than initialization) with 400 Bad Request.
pub(crate) fn session_id_required_response() -> Response<BoxBody<Bytes, Infallible>> {
    Response::builder()
        .status(http::StatusCode::BAD_REQUEST)
        .body(Full::new(Bytes::from("Bad Request: Session ID is required")).boxed())
        .expect("valid response")
}

pub(crate) async fn expect_json<B>(
    body: B,
    max_bytes: usize,
) -> Result<ClientJsonRpcMessage, Response<BoxBody<Bytes, Infallible>>>
where
    B: Body + Send + 'static,
    B::Error: Display,
{
    let mut collected = bytes::BytesMut::new();
    let mut body = std::pin::pin!(body);
    loop {
        let frame = futures::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await;
        match frame {
            None => break,
            Some(Ok(frame)) => {
                let Ok(mut data) = frame.into_data() else {
                    continue;
                };
                if data.remaining() > max_bytes.saturating_sub(collected.len()) {
                    let response = Response::builder()
                        .status(http::StatusCode::PAYLOAD_TOO_LARGE)
                        .body(
                            Full::new(Bytes::from(format!(
                                "Payload Too Large: request body exceeds {max_bytes} bytes"
                            )))
                            .boxed(),
                        )
                        .expect("valid response");
                    return Err(response);
                }
                while data.has_remaining() {
                    let chunk = data.chunk();
                    let chunk_len = chunk.len();
                    collected.extend_from_slice(chunk);
                    data.advance(chunk_len);
                }
            }
            Some(Err(e)) => {
                let response = Response::builder()
                    .status(http::StatusCode::INTERNAL_SERVER_ERROR)
                    .body(
                        Full::new(Bytes::from(format!("Failed to read request body: {e}"))).boxed(),
                    )
                    .expect("valid response");
                return Err(response);
            }
        }
    }

    serde_json::from_slice::<ClientJsonRpcMessage>(&collected).map_err(|e| {
        let error = match serde_json::from_slice::<serde_json::Value>(&collected) {
            Err(_) => JsonRpcError::new(
                None,
                ErrorData::parse_error(format!("Parse error: {e}"), None),
            ),
            Ok(value) => JsonRpcError::new(
                value
                    .get("id")
                    .and_then(|id| serde_json::from_value::<RequestId>(id.clone()).ok()),
                ErrorData::invalid_request(format!("Invalid request: {e}"), None),
            ),
        };
        let body = serde_json::to_vec(&error).expect("serialize JsonRpcError");
        Response::builder()
            .status(http::StatusCode::BAD_REQUEST)
            .header(http::header::CONTENT_TYPE, JSON_MIME_TYPE)
            .body(Full::new(Bytes::from(body)).boxed())
            .expect("valid response")
    })
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use futures::stream;
    use http_body::Frame;
    use http_body_util::StreamBody;

    use super::*;
    use crate::model::{EmptyResult, ErrorCode, JsonRpcResponse, JsonRpcVersion2_0, ServerResult};

    const INITIALIZE_REQUEST: &str = r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test","version":"0.1"}}}"#;

    fn dummy_message() -> ServerJsonRpcMessage {
        ServerJsonRpcMessage::Response(JsonRpcResponse {
            jsonrpc: JsonRpcVersion2_0,
            id: RequestId::Number(1),
            result: ServerResult::EmptyResult(EmptyResult {}),
        })
    }

    #[tokio::test(start_paused = true)]
    async fn keepalive_resets_after_data_and_stops_on_cancel() {
        use futures::FutureExt as _;

        let interval = Duration::from_secs(10);
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let ct = CancellationToken::new();
        let mut body = sse_stream_response(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Some(interval),
            ct.clone(),
        )
        .into_body();

        tokio::time::advance(interval / 2).await;
        tx.send(ServerSseMessage::priming("0", interval))
            .await
            .unwrap();
        let frame = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(frame, "id: 0\nretry: 10000\ndata: \n\n");

        tokio::time::advance(interval / 2).await;
        assert!(body.frame().now_or_never().is_none());
        tokio::time::advance(interval / 2).await;
        assert_eq!(
            body.frame().await.unwrap().unwrap().into_data().unwrap(),
            ":\n\n"
        );

        ct.cancel();
        assert!(body.frame().await.is_none());
    }

    #[test]
    fn invalid_event_id_preserves_message() {
        let message = dummy_message();
        let expected = ServerSseMessage::from_message(message.clone()).into_sse_bytes();
        for id in ["bad\0id", "bad\rid", "bad\nid"] {
            assert_eq!(
                ServerSseMessage::new(id, message.clone()).into_sse_bytes(),
                expected
            );
        }
    }

    #[test]
    fn default_has_all_none() {
        let msg = ServerSseMessage::default();
        assert!(msg.event_id.is_none());
        assert!(msg.message.is_none());
        assert!(msg.retry.is_none());
    }

    #[test]
    fn new_sets_event_id_and_message() {
        let msg = ServerSseMessage::new("42", dummy_message());
        assert_eq!(msg.event_id.as_deref(), Some("42"));
        assert!(msg.message.is_some());
        assert!(msg.retry.is_none());
    }

    #[test]
    fn from_message_has_no_event_id() {
        let msg = ServerSseMessage::from_message(dummy_message());
        assert!(msg.event_id.is_none());
        assert!(msg.message.is_some());
        assert!(msg.retry.is_none());
    }

    #[test]
    fn priming_sets_event_id_and_retry() {
        let msg = ServerSseMessage::priming("0", Duration::from_secs(5));
        assert_eq!(msg.event_id.as_deref(), Some("0"));
        assert!(msg.message.is_none());
        assert_eq!(msg.retry, Some(Duration::from_secs(5)));
    }

    #[tokio::test]
    async fn expect_json_accepts_body_under_limit() {
        let body = Full::new(Bytes::from_static(INITIALIZE_REQUEST.as_bytes()));
        let result = expect_json(body, 4 * 1024 * 1024).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn expect_json_accepts_non_contiguous_body_data() {
        let split = INITIALIZE_REQUEST.len() / 2;
        let data = Bytes::copy_from_slice(&INITIALIZE_REQUEST.as_bytes()[..split]).chain(
            Bytes::copy_from_slice(&INITIALIZE_REQUEST.as_bytes()[split..]),
        );
        let result = expect_json(Full::new(data), 4 * 1024 * 1024).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn expect_json_accepts_multi_frame_body() {
        let split = INITIALIZE_REQUEST.len() / 2;
        let body = StreamBody::new(stream::iter([
            Ok::<_, Infallible>(Frame::data(Bytes::copy_from_slice(
                &INITIALIZE_REQUEST.as_bytes()[..split],
            ))),
            Ok(Frame::data(Bytes::copy_from_slice(
                &INITIALIZE_REQUEST.as_bytes()[split..],
            ))),
        ]));
        let result = expect_json(body, 4 * 1024 * 1024).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn expect_json_rejects_oversized_body() {
        let big_body = Full::new(Bytes::from(vec![b'x'; 128]));
        let result = expect_json(big_body, 64).await;
        let response = result.unwrap_err();
        assert_eq!(response.status(), http::StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn expect_json_rejects_oversized_multi_frame_body() {
        let body = StreamBody::new(stream::iter([
            Ok::<_, Infallible>(Frame::data(Bytes::from_static(b"12345678"))),
            Ok(Frame::data(Bytes::from_static(b"9"))),
        ]));
        let response = expect_json(body, 8).await.unwrap_err();
        assert_eq!(response.status(), http::StatusCode::PAYLOAD_TOO_LARGE);
    }

    async fn expect_json_error(body: &str) -> JsonRpcError {
        let response = expect_json(Full::new(Bytes::from(body.to_owned())), 1024)
            .await
            .unwrap_err();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(
            response.headers()[http::header::CONTENT_TYPE],
            JSON_MIME_TYPE
        );
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        serde_json::from_slice(&bytes).unwrap()
    }

    #[tokio::test]
    async fn expect_json_rejects_unparsable_body_with_parse_error() {
        for body in ["{", "", r#"{"jsonrpc":"2.0","id":1,"method":"ping"} x"#] {
            let error = expect_json_error(body).await;
            assert_eq!(error.id, None, "{body}");
            assert_eq!(error.error.code, ErrorCode::PARSE_ERROR, "{body}");
        }
    }

    #[tokio::test]
    async fn expect_json_rejects_invalid_message_with_invalid_request() {
        for (body, id) in [
            ("null", None),
            ("[]", None),
            (
                r#"{"jsonrpc":"1.0","id":1,"method":"ping"}"#,
                Some(RequestId::Number(1)),
            ),
            (
                r#"{"jsonrpc":"1.0","id":"a","method":"ping"}"#,
                Some(RequestId::String("a".into())),
            ),
            (r#"{"jsonrpc":"1.0","id":true,"method":"ping"}"#, None),
        ] {
            let error = expect_json_error(body).await;
            assert_eq!(error.id, id, "{body}");
            assert_eq!(error.error.code, ErrorCode::INVALID_REQUEST, "{body}");
        }
    }
}
