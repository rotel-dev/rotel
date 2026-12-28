pub mod otlp_grpc;
pub mod otlp_http;

use crate::bounded_channel::bounded;
use crate::receivers::otlp_output::OTLPOutput;
use crate::topology::payload::{Message, MessageMetadata, OtlpAcknowledgement, OtlpMetadata};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::timeout;

#[derive(Debug)]
pub struct OTLPReceiverConfig {
    pub otlp_grpc_endpoint: SocketAddr,
    pub otlp_http_endpoint: SocketAddr,
    pub otlp_grpc_max_recv_msg_size_mib: u64,
    pub otlp_receiver_traces_disabled: bool,
    pub otlp_receiver_metrics_disabled: bool,
    pub otlp_receiver_logs_disabled: bool,
    pub otlp_receiver_traces_http_path: String,
    pub otlp_receiver_metrics_http_path: String,
    pub otlp_receiver_logs_http_path: String,
    pub otlp_receiver_ack_timeout: Option<Duration>,
    pub otlp_http_include_metadata: bool,
    pub otlp_http_headers_to_include: Vec<String>,
    pub otlp_grpc_include_metadata: bool,
    pub otlp_grpc_headers_to_include: Vec<String>,
}

/// Send a message into the pipeline. With `ack_timeout` set, also wait for the pipeline to
/// acknowledge it, so that a later failure is returned to the caller.
///
/// The error describes the failure. After a timeout the message may still be exported.
async fn send_message<T>(
    output: &OTLPOutput<Message<T>>,
    mut message: Message<T>,
    ack_timeout: Option<Duration>,
) -> Result<(), &'static str> {
    const DISCONNECTED: &str = "channel was disconnected";

    let Some(ack_timeout) = ack_timeout else {
        return output.send(message).await.map_err(|_| DISCONNECTED);
    };

    // The message must own the only sender: if it is dropped without being acknowledged, the
    // channel disconnects and the wait ends without running into the timeout.
    let (ack_tx, mut ack_rx) = bounded(1);
    message.metadata = Some(MessageMetadata::otlp(OtlpMetadata::new(ack_tx)));
    output.send(message).await.map_err(|_| DISCONNECTED)?;

    match timeout(ack_timeout, ack_rx.next()).await {
        Ok(Some(OtlpAcknowledgement::Ack)) => Ok(()),
        Ok(Some(OtlpAcknowledgement::Nack)) => Err("export failed"),
        Ok(None) => Err("message was dropped before it was exported"),
        Err(_) => Err("timed out waiting for the export"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bounded_channel::BoundedReceiver;
    use crate::topology::batch::BatchSplittable;
    use crate::topology::payload::Ack;
    use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
    use utilities::otlp::FakeOTLP;

    const LONG: Duration = Duration::from_secs(30);

    fn new_output() -> (
        OTLPOutput<Message<ResourceSpans>>,
        BoundedReceiver<Message<ResourceSpans>>,
    ) {
        let (tx, rx) = bounded(1);
        (OTLPOutput::new(tx), rx)
    }

    fn new_message(spans: usize) -> Message<ResourceSpans> {
        let req = FakeOTLP::trace_service_request_with_spans(1, spans);
        Message::new(None, req.resource_spans, None)
    }

    #[tokio::test]
    async fn does_not_wait_without_ack_timeout() {
        let (output, mut rx) = new_output();

        let res = send_message(&output, new_message(1), None).await;

        assert_eq!(Ok(()), res);
        assert!(rx.next().await.unwrap().metadata.is_none());
    }

    #[tokio::test]
    async fn waits_until_every_part_is_acked() {
        let (output, mut rx) = new_output();
        let send = send_message(&output, new_message(2), Some(LONG));
        tokio::pin!(send);

        let mut rest = tokio::select! {
            _ = &mut send => panic!("returned before the ack"),
            msg = rx.next() => msg.unwrap(),
        };
        let part = rest.split(1);

        part.metadata.unwrap().ack().await.unwrap();
        assert!(timeout(Duration::from_millis(50), &mut send).await.is_err());

        rest.metadata.unwrap().ack().await.unwrap();
        assert_eq!(Ok(()), send.await);
    }

    #[tokio::test]
    async fn fails_without_waiting_when_the_message_is_dropped() {
        let (output, mut rx) = new_output();

        let send = send_message(&output, new_message(1), Some(LONG));
        let (res, _) = tokio::join!(timeout(Duration::from_secs(5), send), async {
            drop(rx.next().await.unwrap())
        });

        assert_eq!(Ok(Err("message was dropped before it was exported")), res);
    }

    #[tokio::test]
    async fn fails_when_the_ack_does_not_arrive_in_time() {
        let (output, _rx) = new_output();

        let res = send_message(&output, new_message(1), Some(Duration::from_millis(20))).await;

        assert_eq!(Err("timed out waiting for the export"), res);
    }
}
