#include "workerd/server/hyperlight/queue_event.rs.h"

#include <workerd/api/queue.h>
#include <workerd/rust/worker/bridge.h>
#include <workerd/rust/worker/ffi.h>
#include <workerd/rust/worker/ffi.rs.h>

#include <kj-rs/date.h>

#include <algorithm>

namespace workerd::server::hyperlight {
namespace {

kj::String toKjString(::rust::Str value) {
  return kj::heapString(value.data(), value.size());
}

kj::String toKjString(const ::rust::String& value) {
  return kj::heapString(value.data(), value.size());
}

}  // namespace

kj::Promise<QueueEventResult> run_queue(workerd::rust::worker::WorkerInterface& worker,
    ::rust::Str queueName,
    ::rust::Slice<const QueueEventMessage> messages,
    const QueueEventMetadata& metadata) {
  auto incomingMessages = kj::heapArrayBuilder<api::IncomingQueueMessage>(messages.size());
  for (const auto& message: messages) {
    kj::Maybe<kj::String> contentType = kj::none;
    KJ_IF_SOME(value, message.content_type) {
      contentType = toKjString(value);
    }
    auto body = kj::heapArray<kj::byte>(message.body.size());
    std::copy(message.body.begin(), message.body.end(), body.begin());
    incomingMessages.add(api::IncomingQueueMessage{
      .id = toKjString(message.id),
      .timestamp = kj_rs::repr::fromNanos(message.timestamp_nanos),
      .body = kj::mv(body),
      .contentType = kj::mv(contentType),
      .attempts = message.attempts,
    });
  }

  api::MessageBatchMetrics metrics;
  metrics.backlogCount = metadata.backlog_count;
  metrics.backlogBytes = metadata.backlog_bytes;
  KJ_IF_SOME(timestamp, metadata.oldest_message_timestamp_nanos) {
    metrics.oldestMessageTimestamp = kj_rs::repr::fromNanos(timestamp);
  }
  auto event = kj::refcounted<api::QueueCustomEvent>(api::QueueEvent::Params{
    .queueName = toKjString(queueName),
    .messages = incomingMessages.finish(),
    .metadata = api::MessageBatchMetadata{.metrics = kj::mv(metrics)},
  });
  auto eventRef = kj::addRef(*event);
  auto result = co_await worker.customEvent(kj::mv(eventRef));

  auto retryBatch = event->getRetryBatch();
  QueueEventRetryBatch retryBatchResult{
    .retry = retryBatch.retry,
    .delay_seconds = kj::none,
  };
  KJ_IF_SOME(delay, retryBatch.delaySeconds) {
    retryBatchResult.delay_seconds = delay;
  }

  ::rust::Vec<::rust::String> explicitAcks;
  for (auto& messageId: event->getExplicitAcks()) {
    explicitAcks.push_back(::rust::String(messageId.begin(), messageId.size()));
  }

  ::rust::Vec<QueueEventRetryMessage> retryMessages;
  for (auto& message: event->getRetryMessages()) {
    kj::Maybe<int32_t> delaySeconds = kj::none;
    KJ_IF_SOME(delay, message.delaySeconds) {
      delaySeconds = delay;
    }
    retryMessages.push_back(QueueEventRetryMessage{
      .id = ::rust::String(message.msgId.begin(), message.msgId.size()),
      .delay_seconds = kj::mv(delaySeconds),
    });
  }

  co_return QueueEventResult{
    .outcome = workerd::rust::worker::toRustOutcome(result.outcome),
    .ack_all = event->getAckAll(),
    .retry_batch = kj::mv(retryBatchResult),
    .explicit_acks = kj::mv(explicitAcks),
    .retry_messages = kj::mv(retryMessages),
  };
}

}  // namespace workerd::server::hyperlight
