#include "demo-fetch.h"

#include <workerd/server/hyperlight/demo_fetch.rs.h>

namespace workerd::server::hyperlight {

::rust::Vec<HeaderBytes> demo_fetch_headers(const kj::HttpHeaders& headers) {
  ::rust::Vec<HeaderBytes> result;
  headers.forEach([&](kj::StringPtr name, kj::StringPtr value) {
    HeaderBytes field;
    for (auto byte: name.asBytes()) field.name.push_back(byte);
    for (auto byte: value.asBytes()) field.value.push_back(byte);
    result.push_back(kj::mv(field));
  });
  return result;
}

void demo_fetch_add_header(kj::HttpHeaders& headers, ::rust::Str name, ::rust::Str value) {
  headers.add(kj::heapString(name.data(), name.size()), kj::heapString(value.data(), value.size()));
}

}  // namespace workerd::server::hyperlight
