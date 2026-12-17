#pragma once

#include <workerd/io/worker-fs.h>
#include <workerd/server/factory/worker-factory.h>

namespace workerd::server::hyperlight {

struct StorageMount;
void install_demo_storage(const WorkerFactory& factory, ::rust::Slice<const StorageMount> mounts);

}  // namespace workerd::server::hyperlight
