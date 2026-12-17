// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde::Deserialize;
use serde::Serialize;
use std::time::Duration;
use std::time::UNIX_EPOCH;
use workerd_capnp::config;

use crate::Executor;
use crate::protocol::Call;
use crate::queue_event;

const DEMO_PROTOCOL_VERSION: u16 = 1;
const MAX_DEMO_BODY_BYTES: usize = 32 * 1024;
const MAX_DEMO_HEADERS: usize = 64;
const MAX_DEMO_HEADER_BYTES: usize = 8 * 1024;
const MAX_DEMO_ENVELOPE_BYTES: usize = 60 * 1024;
const MAX_DEMO_HTTP_RESPONSE_BYTES: usize = 64 * 1024;
const MAX_CONTROL_FRAME_BYTES: usize = 16 * 1024;
const MAX_DEMO_REQUEST_ID_BYTES: usize = 64;
const MAX_DEMO_CRON_BYTES: usize = 256;
const MAX_DEMO_QUEUE_NAME_BYTES: usize = 64;
const MAX_DEMO_QUEUE_MESSAGES: usize = 100;
const RESPONSE_LIMIT: usize = MAX_DEMO_HTTP_RESPONSE_BYTES;
const SERVICE_NAME: &str = "hyperlight-demo-worker";
const SOCKET_NAME: &str = "http";
const CAPNP_CONNECT_HOST: &str = "rpc";
const CONTROL_EXTENSIONS: [&str; 2] = ["safe-point-v1", "tracked-work-drain-v1"];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRequest {
    protocol_version: u16,
    request_id: String,
}

#[derive(Serialize)]
struct GuestCapabilities {
    protocol_version: u16,
    request_id: String,
    extensions: [&'static str; 2],
    max_frame_bytes: usize,
}

#[derive(Serialize)]
struct SafePoint {
    protocol_version: u16,
    request_id: String,
    quiescent: bool,
    active_invocations: u64,
    active_streams: u64,
    active_websockets: u64,
    active_tasks: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScheduledRequest {
    protocol_version: u16,
    request_id: String,
    scheduled_time_unix_ms: u64,
    cron: String,
}

#[derive(Serialize)]
struct ScheduledResponse {
    protocol_version: u16,
    request_id: String,
    outcome: &'static str,
    retry: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueRequest {
    protocol_version: u16,
    request_id: String,
    queue: String,
    messages: Vec<QueueMessage>,
    metadata: QueueMetadata,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueMessage {
    id: String,
    timestamp_unix_ms: u64,
    body_base64: String,
    content_type: Option<String>,
    attempts: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueueMetadata {
    backlog_count: f64,
    backlog_bytes: f64,
    oldest_message_timestamp_unix_ms: Option<u64>,
}

struct QueueInvocation {
    request_id: String,
    queue_name: String,
    messages: Vec<queue_event::bridge::QueueEventMessage>,
    metadata: queue_event::bridge::QueueEventMetadata,
}

#[derive(Serialize)]
struct QueueBatchRetry {
    retry: bool,
    delay_seconds: Option<i32>,
}

#[derive(Serialize)]
struct QueueMessageRetry {
    id: String,
    delay_seconds: Option<i32>,
}

#[derive(Serialize)]
struct QueueResponse {
    protocol_version: u16,
    request_id: String,
    outcome: &'static str,
    ack_all: bool,
    retry_batch: QueueBatchRetry,
    explicit_acks: Vec<String>,
    retry_messages: Vec<QueueMessageRetry>,
}

fn identifier_is_valid(value: &str, max_bytes: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_bytes
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

fn request_id_is_valid(request_id: &str) -> bool {
    identifier_is_valid(request_id, MAX_DEMO_REQUEST_ID_BYTES)
}

fn control_request(input: &str) -> Result<ControlRequest> {
    if input.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("demo control request exceeds size limit");
    }
    let request: ControlRequest = serde_json::from_str(input)?;
    if request.protocol_version != DEMO_PROTOCOL_VERSION
        || !request_id_is_valid(&request.request_id)
    {
        bail!("invalid demo control request");
    }
    Ok(request)
}

fn scheduled_request(input: &str) -> Result<ScheduledRequest> {
    if input.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("scheduled request exceeds size limit");
    }
    let request: ScheduledRequest = serde_json::from_str(input)?;
    if request.protocol_version != DEMO_PROTOCOL_VERSION
        || !request_id_is_valid(&request.request_id)
        || request.cron.is_empty()
        || request.cron.len() > MAX_DEMO_CRON_BYTES
        || request.cron.bytes().any(|byte| byte < b' ' || byte == 0x7f)
    {
        bail!("invalid demo scheduled request");
    }
    Ok(request)
}

fn event_outcome_name(outcome: worker::ffi::bridge::EventOutcome) -> &'static str {
    use worker::ffi::bridge::EventOutcome;
    match outcome {
        EventOutcome::Unknown => "unknown",
        EventOutcome::Ok => "ok",
        EventOutcome::Exception => "exception",
        EventOutcome::ExceededCpu => "exceeded_cpu",
        EventOutcome::KillSwitch => "kill_switch",
        EventOutcome::DaemonDown => "daemon_down",
        EventOutcome::ScriptNotFound => "script_not_found",
        EventOutcome::Canceled => "canceled",
        EventOutcome::ExceededMemory => "exceeded_memory",
        EventOutcome::LoadShed => "load_shed",
        EventOutcome::ResponseStreamDisconnected => "response_stream_disconnected",
        EventOutcome::InternalError => "internal_error",
        EventOutcome::ExceededWallTime => "exceeded_wall_time",
        EventOutcome::Aborted => "aborted",
        _ => "unknown",
    }
}

fn scheduled_response(request_id: String, result: worker::ScheduledResult) -> Result<Vec<u8>> {
    let response = ScheduledResponse {
        protocol_version: DEMO_PROTOCOL_VERSION,
        request_id,
        outcome: event_outcome_name(result.outcome.into()),
        retry: result.retry,
    };
    let response = serde_json::to_vec(&response)?;
    if response.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("scheduled response exceeds size limit");
    }
    Ok(response)
}

fn timestamp_nanos(timestamp_unix_ms: u64) -> Result<i64> {
    i64::try_from(timestamp_unix_ms)
        .ok()
        .and_then(|milliseconds| milliseconds.checked_mul(1_000_000))
        .context("queue timestamp exceeds the supported range")
}

fn queue_request(input: &str) -> Result<QueueInvocation> {
    if input.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("queue request exceeds size limit");
    }
    let request: QueueRequest = serde_json::from_str(input)?;
    if request.protocol_version != DEMO_PROTOCOL_VERSION
        || !request_id_is_valid(&request.request_id)
        || !identifier_is_valid(&request.queue, MAX_DEMO_QUEUE_NAME_BYTES)
        || request.messages.is_empty()
        || request.messages.len() > MAX_DEMO_QUEUE_MESSAGES
        || !request.metadata.backlog_count.is_finite()
        || request.metadata.backlog_count < 0.0
        || !request.metadata.backlog_bytes.is_finite()
        || request.metadata.backlog_bytes < 0.0
    {
        bail!("invalid demo queue request");
    }

    let mut total_body_bytes = 0usize;
    let mut previous_id: Option<String> = None;
    let mut messages = Vec::with_capacity(request.messages.len());
    for message in request.messages {
        if !identifier_is_valid(&message.id, MAX_DEMO_REQUEST_ID_BYTES)
            || previous_id
                .as_deref()
                .is_some_and(|previous| previous >= message.id.as_str())
        {
            bail!("invalid or unsorted queue message IDs");
        }
        previous_id = Some(message.id.clone());

        let body = STANDARD
            .decode(message.body_base64.as_bytes())
            .context("invalid queue message body")?;
        total_body_bytes = total_body_bytes
            .checked_add(body.len())
            .context("queue batch body exceeds size limit")?;
        if total_body_bytes > MAX_DEMO_BODY_BYTES {
            bail!("queue batch body exceeds size limit");
        }
        if message
            .content_type
            .as_deref()
            .is_some_and(|content_type| !matches!(content_type, "text" | "bytes" | "json" | "v8"))
        {
            bail!("invalid queue message content type");
        }

        messages.push(queue_event::bridge::QueueEventMessage {
            id: message.id,
            timestamp_nanos: timestamp_nanos(message.timestamp_unix_ms)?,
            body,
            content_type: message.content_type.into(),
            attempts: message.attempts,
        });
    }

    let oldest_message_timestamp_nanos = request
        .metadata
        .oldest_message_timestamp_unix_ms
        .map(timestamp_nanos)
        .transpose()?
        .into();

    Ok(QueueInvocation {
        request_id: request.request_id,
        queue_name: request.queue,
        messages,
        metadata: queue_event::bridge::QueueEventMetadata {
            backlog_count: request.metadata.backlog_count,
            backlog_bytes: request.metadata.backlog_bytes,
            oldest_message_timestamp_nanos,
        },
    })
}

fn queue_response(
    request_id: String,
    result: queue_event::bridge::QueueEventResult,
) -> Result<Vec<u8>> {
    let response = QueueResponse {
        protocol_version: DEMO_PROTOCOL_VERSION,
        request_id,
        outcome: event_outcome_name(result.outcome),
        ack_all: result.ack_all,
        retry_batch: QueueBatchRetry {
            retry: result.retry_batch.retry,
            delay_seconds: result.retry_batch.delay_seconds.into(),
        },
        explicit_acks: result.explicit_acks,
        retry_messages: result
            .retry_messages
            .into_iter()
            .map(|message| QueueMessageRetry {
                id: message.id,
                delay_seconds: message.delay_seconds.into(),
            })
            .collect(),
    };
    let response = serde_json::to_vec(&response)?;
    if response.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("queue response exceeds size limit");
    }
    Ok(response)
}

fn control_response(name: &str, input: &str) -> Result<Option<Vec<u8>>> {
    let request = match name {
        "runtime_capabilities" | "checkpoint" => control_request(input)?,
        _ => return Ok(None),
    };
    let response = if name == "runtime_capabilities" {
        serde_json::to_vec(&GuestCapabilities {
            protocol_version: DEMO_PROTOCOL_VERSION,
            request_id: request.request_id,
            extensions: CONTROL_EXTENSIONS,
            max_frame_bytes: MAX_CONTROL_FRAME_BYTES,
        })?
    } else {
        serde_json::to_vec(&SafePoint {
            protocol_version: DEMO_PROTOCOL_VERSION,
            request_id: request.request_id,
            quiescent: true,
            active_invocations: 0,
            active_streams: 0,
            active_websockets: 0,
            active_tasks: 0,
        })?
    };
    Ok(Some(response))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerBundle {
    protocol_version: u16,
    worker_version: String,
    compatibility_date: String,
    compatibility_flags: Vec<String>,
    main_module: String,
    modules: Vec<WorkerModule>,
    storage: Option<Vec<crate::demo_storage::Mount>>,
    bindings: Option<Vec<logical::Binding>>,
}

#[path = "demo-logical.rs"]
mod logical;
#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[path = "demo_fetch.rs"]
mod demo_fetch;

#[derive(Clone, Copy, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum ModuleType {
    EsModule,
    CommonJsModule,
    Wasm,
    Text,
    Json,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkerModule {
    name: String,
    #[serde(rename = "type")]
    module_type: ModuleType,
    source: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Header {
    name: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestEnvelope {
    protocol_version: u16,
    request_id: String,
    method: String,
    url: String,
    headers: Vec<Header>,
    body_base64: String,
}

#[derive(Serialize)]
struct ResponseEnvelope {
    protocol_version: u16,
    request_id: String,
    status: u16,
    headers: Vec<Header>,
    body_base64: String,
}

#[cfg(test)]
fn worker_config(input: &str) -> Result<Vec<u8>> {
    Ok(bundle_config(input)?.bytes)
}

struct BundleConfig {
    bytes: Vec<u8>,
    bindings: Vec<logical::Binding>,
    storage: Vec<crate::demo_storage::bridge::StorageMount>,
}

fn bundle_config(input: &str) -> Result<BundleConfig> {
    if input.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("demo WorkerBundle exceeds size limit");
    }
    let bundle: WorkerBundle = serde_json::from_str(input)?;
    let (storage, bindings) = match (bundle.protocol_version, bundle.storage, bundle.bindings) {
        (DEMO_PROTOCOL_VERSION, None, None) => (Vec::new(), Vec::new()),
        (2, Some(storage), None) if !storage.is_empty() => {
            (crate::demo_storage::validate(storage)?, Vec::new())
        }
        (3, Some(storage), Some(bindings)) => {
            logical::validate_bindings(&bindings)?;
            (crate::demo_storage::validate(storage)?, bindings)
        }
        _ => bail!("unsupported demo WorkerBundle protocol version or capability manifest"),
    };
    if bundle.worker_version.is_empty()
        || bundle.worker_version.len() > 256
        || bundle.modules.is_empty()
        || bundle.modules.len() > 32
        || bundle.compatibility_flags.len() > 32
        || bundle.modules[0].name != bundle.main_module
        || bundle.modules[0].module_type != ModuleType::EsModule
    {
        bail!("invalid demo WorkerBundle module manifest");
    }
    if bundle
        .compatibility_flags
        .windows(2)
        .any(|pair| pair[0] >= pair[1])
        || bundle.compatibility_flags.iter().any(|flag| {
            flag.is_empty()
                || flag.len() > 64
                || !flag
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        })
    {
        bail!("invalid demo WorkerBundle compatibility flags");
    }
    for (index, module) in bundle.modules.iter().enumerate() {
        if module.name.is_empty()
            || bundle.modules[..index]
                .iter()
                .any(|previous| previous.name == module.name)
            || (index > 1 && bundle.modules[index - 1].name >= module.name)
        {
            bail!("invalid, duplicate or unsorted demo Worker module name");
        }
    }

    let mut message = capnp::message::Builder::new_default();
    {
        let mut root = message.init_root::<config::Builder>();
        let mut service = root.reborrow().init_services(1).get(0);
        service.set_name(SERVICE_NAME);
        let mut worker = service.init_worker();
        worker.set_compatibility_date(&bundle.compatibility_date);
        let mut flags = worker
            .reborrow()
            .init_compatibility_flags(bundle.compatibility_flags.len() as u32);
        for (index, flag) in bundle.compatibility_flags.iter().enumerate() {
            flags.set(index as u32, flag);
        }
        let mut worker_bindings = worker.reborrow().init_bindings(bindings.len() as u32);
        for (index, binding) in bindings.iter().enumerate() {
            let mut entry = worker_bindings.reborrow().get(index as u32);
            entry.set_name(&binding.name);
            entry.init_service().set_name(&binding.service_name());
        }
        let mut modules = worker.init_modules(bundle.modules.len() as u32);
        for (index, source) in bundle.modules.iter().enumerate() {
            let mut module = modules.reborrow().get(index as u32);
            module.set_name(&source.name);
            match source.module_type {
                ModuleType::EsModule => module.set_es_module(&source.source),
                ModuleType::CommonJsModule => module.set_common_js_module(&source.source),
                ModuleType::Text => module.set_text(&source.source),
                ModuleType::Json => module.set_json(&source.source),
                ModuleType::Wasm => {
                    let bytes = STANDARD
                        .decode(&source.source)
                        .context("invalid base64 in demo Wasm module")?;
                    module.set_wasm(&bytes);
                }
            }
        }
        let mut socket = root.init_sockets(1).get(0);
        socket.set_name(SOCKET_NAME);
        socket
            .reborrow()
            .init_http()
            .set_capnp_connect_host(CAPNP_CONNECT_HOST);
        socket.init_service().set_name(SERVICE_NAME);
    }
    Ok(BundleConfig {
        bytes: capnp::serialize::write_message_to_words(&message),
        bindings,
        storage,
    })
}

fn header_name_is_valid(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

fn request_target(url: &str) -> Result<(String, String)> {
    let remainder = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .context("demo request URL must use HTTP or HTTPS")?;
    let authority_end = remainder
        .find(|character| matches!(character, '/' | '?' | '#'))
        .unwrap_or(remainder.len());
    let authority = remainder[..authority_end].to_owned();
    if authority.is_empty() {
        bail!("demo request URL has no authority");
    }
    let suffix = &remainder[authority_end..];
    let target_end = suffix.find('#').unwrap_or(suffix.len());
    let path_and_query = &suffix[..target_end];
    let target = if path_and_query.is_empty() {
        "/".to_owned()
    } else if path_and_query.starts_with('?') {
        format!("/{path_and_query}")
    } else {
        path_and_query.to_owned()
    };
    Ok((authority, target))
}

fn http_request(envelope: RequestEnvelope) -> Result<Vec<u8>> {
    if envelope.protocol_version != DEMO_PROTOCOL_VERSION
        || envelope.request_id.is_empty()
        || envelope.request_id.len() > 64
        || envelope.method.is_empty()
        || envelope.method.len() > 32
        || !envelope
            .method
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte == b'-')
        || envelope.url.len() > 8 * 1024
        || envelope
            .url
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b' ')
        || envelope.headers.len() > MAX_DEMO_HEADERS
    {
        bail!("invalid demo request envelope");
    }
    let body = STANDARD
        .decode(&envelope.body_base64)
        .context("invalid demo request body base64")?;
    if body.len() > MAX_DEMO_BODY_BYTES {
        bail!("demo request body exceeds limit");
    }
    let (authority, target) = request_target(&envelope.url)?;

    let mut header_bytes = 0_usize;
    let mut has_host = false;
    let mut has_length = false;
    for header in &envelope.headers {
        if !header_name_is_valid(&header.name)
            || header
                .value
                .bytes()
                .any(|byte| (byte < b' ' && byte != b'\t') || byte == 0x7f)
        {
            bail!("invalid demo request header");
        }
        header_bytes = header_bytes
            .checked_add(header.name.len())
            .and_then(|length| length.checked_add(header.value.len()))
            .context("demo request header size overflow")?;
        has_host |= header.name.eq_ignore_ascii_case("host");
        has_length |= header.name.eq_ignore_ascii_case("content-length");
        if header.name.eq_ignore_ascii_case("transfer-encoding") {
            bail!("demo request does not accept transfer-encoded bodies");
        }
        if header.name.eq_ignore_ascii_case("content-length")
            && header.value.parse::<usize>()? != body.len()
        {
            bail!("demo request Content-Length does not match its body");
        }
    }
    if header_bytes > MAX_DEMO_HEADER_BYTES {
        bail!("demo request headers exceed limit");
    }

    let mut request = Vec::new();
    request
        .try_reserve_exact(
            envelope.method.len()
                + target.len()
                + header_bytes
                + authority.len()
                + body.len()
                + 128,
        )
        .context("unable to reserve demo request buffer")?;
    request.extend_from_slice(envelope.method.as_bytes());
    request.extend_from_slice(b" ");
    request.extend_from_slice(target.as_bytes());
    request.extend_from_slice(b" HTTP/1.1\r\n");
    if !has_host {
        request.extend_from_slice(b"Host: ");
        request.extend_from_slice(authority.as_bytes());
        request.extend_from_slice(b"\r\n");
    }
    for header in envelope.headers {
        request.extend_from_slice(header.name.as_bytes());
        request.extend_from_slice(b": ");
        request.extend_from_slice(header.value.as_bytes());
        request.extend_from_slice(b"\r\n");
    }
    if !has_length {
        request.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    }
    request.extend_from_slice(b"\r\n");
    request.extend_from_slice(&body);
    Ok(request)
}

fn decode_chunked(input: &[u8]) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut position = 0_usize;
    loop {
        let line_end = input
            .get(position..)
            .and_then(|tail| tail.windows(2).position(|window| window == b"\r\n"))
            .and_then(|length| position.checked_add(length))
            .context("truncated chunked demo response")?;
        let line = std::str::from_utf8(&input[position..line_end])?;
        let size = line
            .split(';')
            .next()
            .context("invalid demo response chunk size")?;
        if size.is_empty() || !size.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            bail!("invalid demo response chunk size");
        }
        let size = usize::from_str_radix(size, 16)?;
        position = line_end.checked_add(2).context("chunk offset overflow")?;
        if size == 0 {
            let trailer_end = input
                .get(position..)
                .and_then(|tail| tail.windows(4).position(|window| window == b"\r\n\r\n"))
                .map(|length| position + length + 4)
                .or_else(|| {
                    (input.get(position..position + 2) == Some(b"\r\n")).then_some(position + 2)
                })
                .context("truncated demo response trailers")?;
            if trailer_end != input.len() {
                bail!("trailing bytes after chunked demo response");
            }
            return Ok(body);
        }
        let end = position.checked_add(size).context("chunk size overflow")?;
        let next = end.checked_add(2).context("chunk terminator overflow")?;
        if input.get(end..next) != Some(b"\r\n") || next > input.len() {
            bail!("truncated demo response chunk");
        }
        if body
            .len()
            .checked_add(size)
            .is_none_or(|length| length > MAX_DEMO_BODY_BYTES)
        {
            bail!("demo response body exceeds limit");
        }
        body.try_reserve_exact(size)?;
        body.extend_from_slice(&input[position..end]);
        position = next;
    }
}

fn response_envelope(request_id: String, request_method: &str, response: &[u8]) -> Result<Vec<u8>> {
    if response.len() > MAX_DEMO_HTTP_RESPONSE_BYTES {
        bail!("demo HTTP response exceeds limit");
    }
    let mut headers = vec![httparse::EMPTY_HEADER; MAX_DEMO_HEADERS + 1];
    let mut parsed = httparse::Response::new(&mut headers);
    let head_length = match parsed.parse(response)? {
        httparse::Status::Complete(head_length) => head_length,
        httparse::Status::Partial => bail!("truncated demo HTTP response headers"),
    };
    let status = parsed.code.context("demo HTTP response has no status")?;
    let raw_body = &response[head_length..];
    let is_bodyless =
        request_method == "HEAD" || (100..200).contains(&status) || status == 204 || status == 304;

    let mut content_length = None;
    let mut chunked = false;
    let mut output_headers = Vec::new();
    let mut header_bytes = 0_usize;
    for header in parsed.headers {
        let name = std::str::from_utf8(header.name.as_bytes())?;
        let value = std::str::from_utf8(header.value)?;
        if name.eq_ignore_ascii_case("content-length") {
            let length = value.trim().parse::<usize>()?;
            if content_length.is_some_and(|previous| previous != length) {
                bail!("conflicting demo response Content-Length headers");
            }
            content_length = Some(length);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if !value.trim().eq_ignore_ascii_case("chunked") || chunked {
                bail!("unsupported demo response transfer encoding");
            }
            chunked = true;
        } else if !matches!(
            name.to_ascii_lowercase().as_str(),
            "connection" | "keep-alive" | "upgrade" | "trailer"
        ) {
            header_bytes = header_bytes
                .checked_add(name.len())
                .and_then(|length| length.checked_add(value.len()))
                .context("demo response header size overflow")?;
            output_headers.push(Header {
                name: name.to_owned(),
                value: value.trim().to_owned(),
            });
        }
    }
    if header_bytes > MAX_DEMO_HEADER_BYTES {
        bail!("demo response headers exceed limit");
    }
    if chunked && content_length.is_some() {
        bail!("demo HTTP response has both Transfer-Encoding and Content-Length");
    }
    let body = if is_bodyless {
        if !raw_body.is_empty() {
            bail!("bodyless demo HTTP response contains a body");
        }
        Vec::new()
    } else if chunked {
        decode_chunked(raw_body)?
    } else if let Some(length) = content_length {
        if length != raw_body.len() || length > MAX_DEMO_BODY_BYTES {
            bail!("demo response Content-Length does not match its body");
        }
        raw_body.to_vec()
    } else {
        if raw_body.len() > MAX_DEMO_BODY_BYTES {
            bail!("demo response body exceeds limit");
        }
        raw_body.to_vec()
    };

    let envelope = ResponseEnvelope {
        protocol_version: DEMO_PROTOCOL_VERSION,
        request_id,
        status,
        headers: output_headers,
        body_base64: STANDARD.encode(body),
    };
    let json = serde_json::to_vec(&envelope)?;
    if json.len() > MAX_DEMO_ENVELOPE_BYTES {
        bail!("demo response envelope exceeds limit");
    }
    Ok(json)
}

#[cfg(test)]
#[path = "demo-test.rs"]
mod tests;

pub(crate) fn dispatch(
    executor: &mut Executor,
    name: &str,
    argument: &str,
) -> Result<Option<Vec<u8>>> {
    if let Some(response) = control_response(name, argument)? {
        return Ok(Some(response));
    }
    match name {
        "init" => {
            let config = bundle_config(argument)?;
            if executor.configure_started {
                bail!("executor configuration may be attempted only once");
            }
            logical::install(executor, config.bindings)?;
            #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
            demo_fetch::install(executor)?;
            executor.configure_with_storage(
                &config.bytes,
                SOCKET_NAME,
                RESPONSE_LIMIT,
                &config.storage,
            )?;
            Ok(None)
        }
        "fetch_json" => {
            if argument.len() > MAX_DEMO_ENVELOPE_BYTES {
                bail!("demo request envelope exceeds size limit");
            }
            let request: RequestEnvelope = serde_json::from_str(argument)?;
            let request_id = request.request_id.clone();
            let method = request.method.clone();
            let raw_request = http_request(request)?;
            let response = executor.dispatch(Call::Fetch(raw_request))?;
            Ok(Some(response_envelope(request_id, &method, &response)?))
        }
        "scheduled" => {
            let request = scheduled_request(argument)?;
            let time = UNIX_EPOCH
                .checked_add(Duration::from_millis(request.scheduled_time_unix_ms))
                .context("scheduled time exceeds the system clock range")?;
            let result = executor.run_scheduled(&time, &request.cron)?;
            Ok(Some(scheduled_response(request.request_id, result)?))
        }
        "queue" => {
            let request = queue_request(argument)?;
            let result =
                executor.run_queue(request.queue_name, request.messages, request.metadata)?;
            Ok(Some(queue_response(request.request_id, result)?))
        }
        _ => bail!("unknown Workerd demo call"),
    }
}
