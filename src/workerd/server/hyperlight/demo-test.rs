// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

use super::*;

#[test]
fn bundle_config_preserves_module_source_compatibility_and_socket() {
    let input = r#"{
      "protocol_version":1,
      "worker_version":"demo-v1",
      "compatibility_date":"2025-01-01",
      "compatibility_flags":[],
      "main_module":"worker.js",
      "modules":[{"name":"worker.js","type":"esModule","source":"export default {};"}]
    }"#;
    let bytes = worker_config(input).unwrap();
    let message = crate::read_config(&bytes).unwrap();
    let root = message.get_root::<config::Reader>().unwrap();
    let service = root.get_services().unwrap().get(0);
    assert_eq!(service.get_name().unwrap().to_str().unwrap(), SERVICE_NAME);
    let workerd_capnp::service::Which::Worker(worker) = service.which().unwrap() else {
        panic!("worker expected");
    };
    let worker = worker.unwrap();
    assert_eq!(
        worker.get_compatibility_date().unwrap().to_str().unwrap(),
        "2025-01-01"
    );
    let workerd_capnp::worker::Which::Modules(modules) = worker.which().unwrap() else {
        panic!("module-based worker expected");
    };
    assert_eq!(
        modules
            .unwrap()
            .get(0)
            .get_name()
            .unwrap()
            .to_str()
            .unwrap(),
        "worker.js"
    );
    let socket = root.get_sockets().unwrap().get(0);
    assert_eq!(socket.get_name().unwrap().to_str().unwrap(), SOCKET_NAME);
    let workerd_capnp::socket::Which::Http(http) = socket.which().unwrap() else {
        panic!("HTTP socket expected");
    };
    assert_eq!(
        http.unwrap()
            .get_capnp_connect_host()
            .unwrap()
            .to_str()
            .unwrap(),
        CAPNP_CONNECT_HOST
    );
}

#[test]
fn request_mapping_preserves_path_headers_and_binary_body() {
    let request = RequestEnvelope {
        protocol_version: 1,
        request_id: "r1".into(),
        method: "POST".into(),
        url: "https://example.test/echo?x=1".into(),
        headers: vec![Header {
            name: "x-test".into(),
            value: "value".into(),
        }],
        body_base64: "AAEC".into(),
    };
    assert_eq!(
        http_request(request).unwrap(),
        b"POST /echo?x=1 HTTP/1.1\r\nHost: example.test\r\nx-test: value\r\nContent-Length: 3\r\n\r\n\0\x01\x02"
    );
}

#[test]
fn chunked_response_becomes_a_bounded_json_envelope() {
    let response = b"HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nX-Result: yes\r\n\r\n3\r\nok!\r\n0\r\n\r\n";
    let json = response_envelope("r2".into(), "GET", response).unwrap();
    let parsed: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(parsed["status"], 201);
    assert_eq!(parsed["request_id"], "r2");
    assert_eq!(parsed["body_base64"], "b2sh");
}

#[test]
fn bundle_protocol_mismatch_is_not_silently_downgraded() {
    let error = worker_config(
        r#"{"protocol_version":4,"worker_version":"demo-v1","compatibility_date":"2025-01-01","compatibility_flags":[],"main_module":"worker.js","modules":[]}"#,
    )
    .unwrap_err();
    assert!(error.to_string().contains("unsupported demo WorkerBundle protocol version"));
}

#[test]
fn logical_manifest_maps_only_declared_bindings() {
    let input = r#"{"protocol_version":3,"worker_version":"demo-v1","compatibility_date":"2025-01-01","compatibility_flags":[],"main_module":"worker.js","modules":[{"name":"worker.js","type":"esModule","source":"export default {};"}],"storage":[],"bindings":[{"name":"settings","kind":"kv"}]}"#;
    let bundle = bundle_config(input).unwrap();
    let message = crate::read_config(&bundle.bytes).unwrap();
    let root = message.get_root::<config::Reader>().unwrap();
    let service = root.get_services().unwrap().get(0);
    let workerd_capnp::service::Which::Worker(worker) = service.which().unwrap() else {
        panic!("worker expected");
    };
    let entries = worker.unwrap().get_bindings().unwrap();
    let entry = entries.get(0);
    assert_eq!(entries.len(), 1);
    assert_eq!(entry.get_name().unwrap().to_str().unwrap(), "settings");
    assert_eq!(bundle.bindings[0].service_name(), "demo-logical-settings");
    assert!(bundle_config(&input.replace(r#""storage":[]"#, r#""storage":[{}]"#)).is_err());
    assert!(bundle_config(&input.replace(r#""kind":"kv""#, r#""kind":"webhook""#)).is_err());
}

#[test]
fn storage_manifest_admits_only_ordered_named_mounts() {
    let input = r#"{"protocol_version":2,"worker_version":"demo-v1","compatibility_date":"2025-01-01","compatibility_flags":[],"main_module":"worker.js","modules":[{"name":"worker.js","type":"esModule","source":"export default {};"}],"storage":[{"name":"readonly","mode":"ro"},{"name":"scratch","mode":"rw"}]}"#;
    let bundle = bundle_config(input).unwrap();
    let mounts: Vec<_> = bundle
        .storage
        .iter()
        .map(|mount| (mount.name.as_str(), mount.writable))
        .collect();
    assert_eq!(mounts, [("readonly", false), ("scratch", true)]);
    assert!(bundle_config(&input.replace("scratch", "../scratch")).is_err());
    assert!(bundle_config(&input.replace("scratch", "readonly")).is_err());
    assert!(bundle_config(&input.replace("scratch", "aa")).is_err());
}

#[test]
fn control_responses_echo_ids_and_report_only_supported_runtime_features() {
    let capabilities = control_response(
        "runtime_capabilities",
        r#"{"protocol_version":1,"request_id":"completion-capabilities"}"#,
    )
    .unwrap()
    .unwrap();
    let capabilities: serde_json::Value = serde_json::from_slice(&capabilities).unwrap();
    assert_eq!(
        capabilities,
        serde_json::json!({
            "protocol_version": 1,
            "request_id": "completion-capabilities",
            "extensions": ["safe-point-v1", "tracked-work-drain-v1"],
            "max_frame_bytes": 16384
        })
    );

    let safe_point = control_response(
        "checkpoint",
        r#"{"protocol_version":1,"request_id":"invocation-completion"}"#,
    )
    .unwrap()
    .unwrap();
    let safe_point: serde_json::Value = serde_json::from_slice(&safe_point).unwrap();
    assert_eq!(
        safe_point,
        serde_json::json!({
            "protocol_version": 1,
            "request_id": "invocation-completion",
            "quiescent": true,
            "active_invocations": 0,
            "active_streams": 0,
            "active_websockets": 0,
            "active_tasks": 0
        })
    );
}

#[test]
fn control_requests_reject_invalid_version_ids_and_extra_fields() {
    for input in [
        r#"{"protocol_version":2,"request_id":"capabilities"}"#,
        r#"{"protocol_version":1,"request_id":""}"#,
        r#"{"protocol_version":1,"request_id":"bad/id"}"#,
        r#"{"protocol_version":1,"request_id":"capabilities","extra":true}"#,
    ] {
        assert!(control_response("runtime_capabilities", input).is_err());
    }
}

#[test]
fn scheduled_requests_reject_invalid_contract_values() {
    for input in [
        r#"{"protocol_version":2,"request_id":"r1","scheduled_time_unix_ms":1,"cron":"* * * * *"}"#,
        r#"{"protocol_version":1,"request_id":"","scheduled_time_unix_ms":1,"cron":"* * * * *"}"#,
        r#"{"protocol_version":1,"request_id":"r1","scheduled_time_unix_ms":1,"cron":""}"#,
        r#"{"protocol_version":1,"request_id":"r1","scheduled_time_unix_ms":1,"cron":"* * * * *\n"}"#,
        r#"{"protocol_version":1,"request_id":"r1","scheduled_time_unix_ms":1,"cron":"* * * * *","extra":true}"#,
    ] {
        assert!(scheduled_request(input).is_err());
    }
}

#[test]
fn scheduled_response_preserves_request_id_outcome_and_retry() {
    let result = worker::ScheduledResult {
        retry: true,
        outcome: worker::ffi::bridge::EventOutcome::Ok.into(),
    };
    let response: serde_json::Value =
        serde_json::from_slice(&scheduled_response("scheduled-proof".into(), result).unwrap())
            .unwrap();
    assert_eq!(
        response,
        serde_json::json!({
            "protocol_version": 1,
            "request_id": "scheduled-proof",
            "outcome": "ok",
            "retry": true
        })
    );
}

#[test]
fn queue_requests_decode_messages_and_metadata() {
    let request = queue_request(
        r#"{
          "protocol_version":1,
          "request_id":"queue-proof",
          "queue":"jobs",
          "messages":[
            {"id":"message-1","timestamp_unix_ms":1767225600000,"body_base64":"b25l","content_type":"text","attempts":1},
            {"id":"message-2","timestamp_unix_ms":1767225601000,"body_base64":"dHdv","content_type":"text","attempts":2}
          ],
          "metadata":{"backlog_count":2.0,"backlog_bytes":6.0,"oldest_message_timestamp_unix_ms":1767225600000}
        }"#,
    )
    .unwrap();

    assert_eq!(request.request_id, "queue-proof");
    assert_eq!(request.queue_name, "jobs");
    assert_eq!(request.messages.len(), 2);
    assert_eq!(request.messages[0].body, b"one");
    assert_eq!(
        request.messages[0].timestamp_nanos,
        1_767_225_600_000_000_000
    );
    assert_eq!(request.messages[1].body, b"two");
    assert_eq!(request.metadata.backlog_count, 2.0);
    assert_eq!(
        Option::from(request.metadata.oldest_message_timestamp_nanos),
        Some(1_767_225_600_000_000_000)
    );
}

#[test]
fn queue_requests_reject_invalid_contract_values() {
    for input in [
        r#"{"protocol_version":2,"request_id":"r1","queue":"jobs","messages":[],"metadata":{"backlog_count":0.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
        r#"{"protocol_version":1,"request_id":"r1","queue":"","messages":[],"metadata":{"backlog_count":0.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
        r#"{"protocol_version":1,"request_id":"r1","queue":"jobs","messages":[{"id":"message-2","timestamp_unix_ms":1,"body_base64":"","content_type":null,"attempts":1},{"id":"message-1","timestamp_unix_ms":1,"body_base64":"","content_type":null,"attempts":1}],"metadata":{"backlog_count":0.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
        r#"{"protocol_version":1,"request_id":"r1","queue":"jobs","messages":[{"id":"message-1","timestamp_unix_ms":1,"body_base64":"!","content_type":null,"attempts":1}],"metadata":{"backlog_count":0.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
        r#"{"protocol_version":1,"request_id":"r1","queue":"jobs","messages":[{"id":"message-1","timestamp_unix_ms":1,"body_base64":"","content_type":"invalid","attempts":1}],"metadata":{"backlog_count":0.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
        r#"{"protocol_version":1,"request_id":"r1","queue":"jobs","messages":[{"id":"message-1","timestamp_unix_ms":1,"body_base64":"","content_type":null,"attempts":1}],"metadata":{"backlog_count":-1.0,"backlog_bytes":0.0,"oldest_message_timestamp_unix_ms":null}}"#,
    ] {
        assert!(queue_request(input).is_err());
    }
}

#[test]
fn queue_response_preserves_acknowledgements_and_retries() {
    let result = queue_event::bridge::QueueEventResult {
        outcome: worker::ffi::bridge::EventOutcome::Ok,
        ack_all: false,
        retry_batch: queue_event::bridge::QueueEventRetryBatch {
            retry: false,
            delay_seconds: None.into(),
        },
        explicit_acks: vec!["message-1".into()],
        retry_messages: vec![queue_event::bridge::QueueEventRetryMessage {
            id: "message-2".into(),
            delay_seconds: Some(7).into(),
        }],
    };
    let response: serde_json::Value =
        serde_json::from_slice(&queue_response("queue-proof".into(), result).unwrap()).unwrap();

    assert_eq!(
        response,
        serde_json::json!({
            "protocol_version": 1,
            "request_id": "queue-proof",
            "outcome": "ok",
            "ack_all": false,
            "retry_batch": {"retry": false, "delay_seconds": null},
            "explicit_acks": ["message-1"],
            "retry_messages": [{"id": "message-2", "delay_seconds": 7}]
        })
    );
}
