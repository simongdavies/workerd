#pragma once

#include <kj/compat/http.h>

#include <rust/cxx.h>

namespace workerd::server::hyperlight {

struct HeaderBytes;
::rust::Vec<HeaderBytes> demo_fetch_headers(const kj::HttpHeaders& headers);
void demo_fetch_add_header(kj::HttpHeaders& headers, ::rust::Str name, ::rust::Str value);

}  // namespace workerd::server::hyperlight
