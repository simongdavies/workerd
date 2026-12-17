#![allow(
    unsafe_code,
    reason = "contains a cxx bridge, which expands to unsafe FFI glue"
)]

#[expect(unused_imports, reason = "referenced by cxx::bridge declarations")]
use kj_rs::KjMaybe;
#[expect(unused_imports, reason = "referenced by cxx::bridge declarations")]
use std::pin::Pin;

#[cxx::bridge(namespace = "workerd::server::hyperlight")]
pub mod bridge {
    #[namespace = "workerd::rust::worker"]
    unsafe extern "C++" {
        include!("workerd/rust/worker/ffi.rs.h");
        type EventOutcome = worker::ffi::bridge::EventOutcome;
        type WorkerInterface = worker::ffi::bridge::WorkerInterface;
    }

    unsafe extern "C++" {
        include!("workerd/server/hyperlight/queue_event.h");
        async unsafe fn run_queue<'a>(
            worker: Pin<&'a mut WorkerInterface>,
            queue_name: &'a str,
            messages: &'a [QueueEventMessage],
            metadata: &'a QueueEventMetadata,
        ) -> Result<QueueEventResult>;
    }

    #[derive(Debug)]
    pub struct QueueEventMessage {
        pub id: String,
        pub timestamp_nanos: i64,
        pub body: Vec<u8>,
        pub content_type: KjMaybe<String>,
        pub attempts: u16,
    }

    #[derive(Debug)]
    pub struct QueueEventMetadata {
        pub backlog_count: f64,
        pub backlog_bytes: f64,
        pub oldest_message_timestamp_nanos: KjMaybe<i64>,
    }

    #[derive(Debug)]
    pub struct QueueEventRetryBatch {
        pub retry: bool,
        pub delay_seconds: KjMaybe<i32>,
    }

    #[derive(Debug)]
    pub struct QueueEventRetryMessage {
        pub id: String,
        pub delay_seconds: KjMaybe<i32>,
    }

    #[derive(Debug)]
    pub struct QueueEventResult {
        pub outcome: EventOutcome,
        pub ack_all: bool,
        pub retry_batch: QueueEventRetryBatch,
        pub explicit_acks: Vec<String>,
        pub retry_messages: Vec<QueueEventRetryMessage>,
    }
}
