#pragma once

#include <workerd/rust/worker/ffi.h>

#include <kj/async.h>

namespace workerd::server::hyperlight {

struct QueueEventMessage;
struct QueueEventMetadata;
struct QueueEventResult;

kj::Promise<QueueEventResult> run_queue(workerd::rust::worker::WorkerInterface& worker,
    ::rust::Str queueName,
    ::rust::Slice<const QueueEventMessage> messages,
    const QueueEventMetadata& metadata);

}  // namespace workerd::server::hyperlight
