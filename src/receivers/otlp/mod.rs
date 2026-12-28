pub mod otlp_grpc;
pub mod otlp_http;

use crate::bounded_channel::bounded;
use crate::receivers::otlp_output::OTLPOutput;
use crate::topology::payload::{Message, MessageMetadata, OtlpAcknowledgement, OtlpMetadata};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::select;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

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

/// How long requests can still wait once the receiver starts to shut down. Must be shorter than the
/// time the agent gives the receivers to exit.
const SHUTDOWN_ACK_TIMEOUT: Duration = Duration::from_secs(2);

/// Makes a request wait until the exporters acknowledge it.
#[derive(Clone)]
struct AckWait {
    timeout: Duration,
    shutdown_deadline: CancellationToken,
}

impl AckWait {
    fn new(timeout: Duration, shutdown: CancellationToken) -> Self {
        // One deadline for all requests, also for those that arrive during the shutdown
        let shutdown_deadline = CancellationToken::new();
        let deadline = shutdown_deadline.clone();
        tokio::spawn(async move {
            shutdown.cancelled().await;
            sleep(SHUTDOWN_ACK_TIMEOUT).await;
            deadline.cancel();
        });

        Self {
            timeout,
            shutdown_deadline,
        }
    }
}

/// Send a message into the pipeline. With `ack_wait` set, also wait for the pipeline to acknowledge
/// it, so that a later failure is returned to the caller.
///
/// The error describes the failure. After a timeout the message may still be exported.
async fn send_message<T>(
    output: &OTLPOutput<Message<T>>,
    mut message: Message<T>,
    ack_wait: Option<&AckWait>,
) -> Result<(), &'static str> {
    const DISCONNECTED: &str = "channel was disconnected";

    let Some(ack_wait) = ack_wait else {
        return output.send(message).await.map_err(|_| DISCONNECTED);
    };

    // The message must own the only sender: if it is dropped without being acknowledged, the
    // channel disconnects and the wait ends without running into the timeout.
    let (ack_tx, mut ack_rx) = bounded(1);
    message.metadata = Some(MessageMetadata::otlp(OtlpMetadata::new(ack_tx)));

    // The timeouts include the time to queue the message. Until it is queued, dropping the future
    // withdraws it.
    let acknowledged = async {
        output.send(message).await.map_err(|_| DISCONNECTED)?;
        match ack_rx.next().await {
            Some(OtlpAcknowledgement::Ack) => Ok(()),
            Some(OtlpAcknowledgement::Nack) => Err("export failed"),
            None => Err("message was dropped before it was exported"),
        }
    };
    select! {
        biased;
        result = acknowledged => result,
        _ = sleep(ack_wait.timeout) => Err("timed out waiting for the export"),
        _ = ack_wait.shutdown_deadline.cancelled() => Err("shutting down before the export finished"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bounded_channel::BoundedReceiver;
    use crate::topology::batch::BatchSplittable;
    use crate::topology::payload::Ack;
    use opentelemetry_proto::tonic::trace::v1::ResourceSpans;
    use tokio::time::{Instant, timeout};
    use utilities::otlp::FakeOTLP;

    fn wait_for(timeout: Duration) -> AckWait {
        AckWait::new(timeout, CancellationToken::new())
    }

    fn long_wait() -> AckWait {
        wait_for(Duration::from_secs(30))
    }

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
        let ack_wait = long_wait();
        let send = send_message(&output, new_message(2), Some(&ack_wait));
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

        let ack_wait = long_wait();
        let send = send_message(&output, new_message(1), Some(&ack_wait));
        let (res, _) = tokio::join!(timeout(Duration::from_secs(5), send), async {
            drop(rx.next().await.unwrap())
        });

        assert_eq!(Ok(Err("message was dropped before it was exported")), res);
    }

    #[tokio::test]
    async fn fails_when_the_ack_does_not_arrive_in_time() {
        let (output, _rx) = new_output();

        let ack_wait = wait_for(Duration::from_millis(20));
        let res = send_message(&output, new_message(1), Some(&ack_wait)).await;

        assert_eq!(Err("timed out waiting for the export"), res);
    }

    #[tokio::test]
    async fn timeout_includes_queueing_and_withdraws_the_message() {
        let (output, mut rx) = new_output();
        output.send(new_message(1)).await.unwrap(); // fills the queue

        let ack_wait = wait_for(Duration::from_millis(20));
        let send = send_message(&output, new_message(2), Some(&ack_wait));
        let res = timeout(Duration::from_secs(5), send).await;

        assert_eq!(Ok(Err("timed out waiting for the export")), res);
        assert_eq!(1, rx.next().await.unwrap().payload.len());
        assert!(rx.try_recv().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn requests_that_arrive_during_shutdown_share_its_deadline() {
        let (output, _rx) = new_output();
        let shutdown = CancellationToken::new();
        let ack_wait = AckWait::new(Duration::from_secs(30), shutdown.clone());

        let start = Instant::now();
        shutdown.cancel();
        sleep(SHUTDOWN_ACK_TIMEOUT / 2).await;
        let res = send_message(&output, new_message(1), Some(&ack_wait)).await;

        assert_eq!(Err("shutting down before the export finished"), res);
        assert!(start.elapsed() < SHUTDOWN_ACK_TIMEOUT + Duration::from_millis(10));
    }
}
