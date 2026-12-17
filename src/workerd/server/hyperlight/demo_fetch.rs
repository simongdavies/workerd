#![allow(
    unsafe_code,
    reason = "contains a cxx bridge, which expands to unsafe FFI glue"
)]

use std::{cell::Cell, pin::Pin, rc::Rc, time::Duration};

use anyhow::{Result, bail, ensure};
use kj::http::{
    ConnectResponse, ConnectSettings, HeadersRef, Method, Service, ServiceResponse, ServiceResult,
};
use kj::io::{AsyncInputStream, AsyncIoStream};
use kj_rs::KjOwn;
use serde::{Deserialize, Serialize};
use worker::Interface as _;
use workerd_server::channels::{
    Channel, PendingToken, RequestMetadata, TokenUsage, WorkerInterface,
};

use super::logical::transport::{Arg, Broker, HostType};

const CHUNK: usize = 8 * 1024;
const MAX_HEADERS: usize = 64 * 1024;
const MAX_UPLOAD: usize = 1024 * 1024;
const MAX_DOWNLOAD: usize = 4 * 1024 * 1024;
const POLL_INTERVAL: Duration = Duration::from_millis(1);

#[cxx::bridge(namespace = "workerd::server::hyperlight")]
pub mod bridge {
    struct HeaderBytes {
        name: Vec<u8>,
        value: Vec<u8>,
    }

    #[namespace = "kj::rust"]
    unsafe extern "C++" {
        include!("workerd/rust/kj/http.rs.h");
        type HttpHeaders = kj::http::ffi::HttpHeaders;
    }

    unsafe extern "C++" {
        include!("workerd/server/hyperlight/demo-fetch.h");
        fn demo_fetch_headers(headers: &HttpHeaders) -> Vec<HeaderBytes>;
        fn demo_fetch_add_header(
            headers: Pin<&mut HttpHeaders>,
            name: &str,
            value: &str,
        ) -> Result<()>;
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Header {
    name: String,
    value: String,
}

#[derive(Deserialize)]
struct BrokerFailure {
    code: String,
    message: String,
}

#[derive(Deserialize)]
struct Start {
    protocol_version: u32,
    operation_id: u64,
    max_write_chunk: usize,
    max_read_chunk: usize,
    error: Option<BrokerFailure>,
}

#[derive(Deserialize)]
struct Poll {
    protocol_version: u32,
    operation_id: u64,
    state: String,
    response: Option<Metadata>,
    error: Option<BrokerFailure>,
}

#[derive(Deserialize)]
struct Metadata {
    protocol_version: u32,
    request_id: String,
    status: u16,
    header_block_length: usize,
    body_length: Option<usize>,
}

struct Operation<'a> {
    broker: &'a Broker,
    id: u64,
    write_chunk: usize,
    read_chunk: usize,
    collected: bool,
}

impl Drop for Operation<'_> {
    fn drop(&mut self) {
        if !self.collected {
            match self
                .broker
                .call_i32("WorkerdFetchV2Cancel", &[Arg::U64(self.id)])
            {
                Ok(0) => (),
                Ok(code) if code == -libc::ENOENT => (),
                result => eprintln!("demo fetch cancellation failed for {}: {result:?}", self.id),
            }
        }
    }
}

impl Operation<'_> {
    async fn write_all(&self, mut bytes: &[u8]) -> Result<bool> {
        while !bytes.is_empty() {
            let chunk = &bytes[..bytes.len().min(self.write_chunk)];
            let count = self.broker.call_i32(
                "WorkerdFetchV2Write",
                &[Arg::U64(self.id), Arg::Bytes(chunk)],
            )?;
            match count {
                n if n == -libc::EAGAIN => tokio::time::sleep(POLL_INTERVAL).await,
                n if n == -libc::EPIPE => return Ok(false),
                n if n > 0 && n as usize <= chunk.len() => bytes = &bytes[n as usize..],
                n => bail!("invalid fetch broker write result: {n}"),
            }
        }
        Ok(true)
    }

    fn poll(&self) -> Result<Poll> {
        let bytes = self.broker.call_bytes(
            "WorkerdFetchV2Poll",
            HostType::String,
            &[Arg::U64(self.id)],
            MAX_HEADERS,
        )?;
        let poll: Poll = serde_json::from_slice(&bytes)?;
        ensure!(
            poll.protocol_version == 2 && poll.operation_id == self.id,
            "fetch broker poll did not match its operation"
        );
        Ok(poll)
    }

    async fn read_to_end(&mut self, limit: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        loop {
            let chunk = self.broker.call_bytes(
                "WorkerdFetchV2Read",
                HostType::Bytes,
                &[Arg::U64(self.id), Arg::U64(self.read_chunk as u64)],
                self.read_chunk + 1,
            )?;
            match chunk.as_slice() {
                [0] => tokio::time::sleep(POLL_INTERVAL).await,
                [1, data @ ..] if !data.is_empty() && data.len() <= limit - bytes.len() => {
                    bytes.extend_from_slice(data);
                }
                [2] => {
                    self.collected = true;
                    return Ok(bytes);
                }
                _ => bail!("invalid or oversized fetch broker response chunk"),
            }
        }
    }
}

#[derive(Clone)]
struct FetchChannel {
    broker: Rc<Broker>,
    sequence: Rc<Cell<u64>>,
}

pub(super) fn install(executor: &mut crate::Executor) -> Result<()> {
    let channel = FetchChannel {
        broker: Rc::new(Broker::open()?),
        sequence: Rc::new(Cell::new(0)),
    };
    executor
        .channels
        .insert("internet".into(), Rc::new(channel));
    Ok(())
}

impl Channel for FetchChannel {
    fn start_request(
        &self,
        _: KjOwn<RequestMetadata>,
    ) -> workerd_server::Result<KjOwn<WorkerInterface>> {
        Ok(self.clone().into_kj())
    }

    fn token(&self, _: TokenUsage) -> workerd_server::Result<KjOwn<PendingToken>> {
        Err(kj::failed!("demo fetch channel cannot be transferred"))
    }
}

impl FetchChannel {
    async fn exchange(
        &self,
        method: Method,
        url: &[u8],
        headers: HeadersRef<'_>,
        body: Pin<&mut AsyncInputStream>,
    ) -> Result<std::result::Result<(Metadata, Vec<Header>, Vec<u8>), BrokerFailure>> {
        let sequence = self
            .sequence
            .get()
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("demo fetch request ID exhausted"))?;
        self.sequence.set(sequence);
        let request_id = format!("demo-fetch-{sequence}");
        let mut upload = vec![0; MAX_UPLOAD + 1];
        let length = body
            .try_read(&mut upload, MAX_UPLOAD + 1)
            .await
            .map_err(crate::engine_error)?;
        ensure!(length <= MAX_UPLOAD, "demo fetch upload exceeds size limit");
        let headers = bridge::demo_fetch_headers(headers.as_ffi())
            .into_iter()
            .map(|header| {
                Ok(Header {
                    name: String::from_utf8(header.name)?,
                    value: String::from_utf8(header.value)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let header_block = serde_json::to_vec(&headers)?;
        ensure!(
            header_block.len() <= MAX_HEADERS,
            "demo fetch headers exceed size limit"
        );
        let method = if method == Method::MSEARCH {
            "M-SEARCH".into()
        } else {
            format!("{method:?}")
        };
        let request = serde_json::to_vec(&serde_json::json!({
            "protocol_version": 2,
            "request_id": request_id,
            "method": method,
            "url": std::str::from_utf8(url)?,
            "header_block_length": header_block.len(),
            "body_length": length,
            "preferred_write_chunk": CHUNK,
            "preferred_read_chunk": CHUNK,
        }))?;
        let start: Start = serde_json::from_slice(&self.broker.call_bytes(
            "WorkerdFetchV2Start",
            HostType::String,
            &[Arg::String(&request)],
            MAX_HEADERS,
        )?)?;
        ensure!(
            start.protocol_version == 2,
            "invalid fetch broker start protocol"
        );
        if let Some(error) = start.error {
            ensure!(
                start.operation_id == 0,
                "failed fetch start returned an operation"
            );
            return Ok(Err(error));
        }
        ensure!(
            start.operation_id != 0,
            "fetch start is missing its operation"
        );
        let mut operation = Operation {
            broker: &self.broker,
            id: start.operation_id,
            write_chunk: start.max_write_chunk,
            read_chunk: start.max_read_chunk,
            collected: false,
        };
        ensure!(
            (1..=CHUNK).contains(&operation.write_chunk)
                && (1..=CHUNK).contains(&operation.read_chunk),
            "invalid fetch broker chunk limits"
        );
        if operation.write_all(&header_block).await?
            && operation.write_all(&upload[..length]).await?
        {
            let code = operation
                .broker
                .call_i32("WorkerdFetchV2Finish", &[Arg::U64(operation.id)])?;
            ensure!(
                code == 0 || code == -libc::EPIPE,
                "fetch broker finish failed: {code}"
            );
        }
        let metadata = loop {
            let poll = operation.poll()?;
            match (poll.state.as_str(), poll.response, poll.error) {
                ("response" | "complete", Some(metadata), None) => break metadata,
                ("complete", None, Some(error)) => {
                    operation.collected = true;
                    return Ok(Err(error));
                }
                ("uploading", None, None) => tokio::time::sleep(POLL_INTERVAL).await,
                _ => bail!("invalid fetch broker poll state: {}", poll.state),
            }
        };
        ensure!(
            metadata.protocol_version == 2
                && metadata.request_id == request_id
                && (200..=599).contains(&metadata.status)
                && (1..=MAX_HEADERS).contains(&metadata.header_block_length)
                && metadata.body_length.is_none_or(|len| len <= MAX_DOWNLOAD),
            "invalid fetch broker response metadata"
        );
        let mut bytes = operation
            .read_to_end(metadata.header_block_length + MAX_DOWNLOAD)
            .await?;
        ensure!(
            bytes.len() >= metadata.header_block_length,
            "incomplete fetch broker headers"
        );
        let body = bytes.split_off(metadata.header_block_length);
        ensure!(
            metadata.body_length.is_none_or(|len| len == body.len()),
            "fetch broker body length mismatch"
        );
        Ok(Ok((metadata, serde_json::from_slice(&bytes)?, body)))
    }
}

#[async_trait::async_trait(?Send)]
impl Service for FetchChannel {
    async fn request<'a>(
        &'a mut self,
        method: Method,
        url: &'a [u8],
        headers: HeadersRef<'a>,
        body: Pin<&'a mut AsyncInputStream>,
        response: ServiceResponse<'a>,
    ) -> ServiceResult {
        let (metadata, fields, body) = match self.exchange(method, url, headers, body).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(error)) => {
                let BrokerFailure { code, message } = error;
                return Err(kj::failed!(
                    "jsg.Error: outbound fetch rejected by host ({code}): {message}"
                )
                .into());
            }
            Err(error) => return Err(kj::failed!("demo fetch transport: {error:#}").into()),
        };
        let mut headers = headers.clone_shallow();
        headers.clear();
        for field in fields {
            bridge::demo_fetch_add_header(headers.as_ffi_mut(), &field.name, &field.value)?;
        }
        response
            .send(
                u32::from(metadata.status),
                "",
                &headers,
                Some(body.len() as u64),
            )?
            .write(&body)
            .await?;
        Ok(())
    }

    async fn connect<'a>(
        &'a mut self,
        _: &'a [u8],
        _: HeadersRef<'a>,
        _: Pin<&'a mut AsyncIoStream>,
        _: ConnectResponse<'a>,
        _: ConnectSettings<'a>,
    ) -> ServiceResult {
        Err(kj::not_implemented!("demo fetch does not support CONNECT").into())
    }
}

#[async_trait::async_trait(?Send)]
impl worker::Interface for FetchChannel {
    async fn run_scheduled(
        &mut self,
        _: &std::time::SystemTime,
        _: &str,
    ) -> worker::Result<worker::ScheduledResult> {
        Err(kj::not_implemented!("demo fetch does not support scheduled events").into())
    }

    async fn run_alarm(
        &mut self,
        _: &std::time::SystemTime,
        _: u32,
    ) -> worker::Result<worker::AlarmResult> {
        Err(kj::not_implemented!("demo fetch does not support alarms").into())
    }
}
