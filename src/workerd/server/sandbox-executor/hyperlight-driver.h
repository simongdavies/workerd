// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The Hyperlight Authors.

#pragma once

#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ioctl.h>
#include <unistd.h>

#include <kj/array.h>
#include <kj/common.h>
#include <kj/debug.h>
#include <kj/string.h>

namespace workerd::server::sandbox_executor {

using DispatchFunction = int (*)(const uint8_t*, size_t);

static constexpr auto CALL_DEVICE = "/dev/hlcall";
static constexpr unsigned long CALL_MAX_LENGTH = _IOR('H', 1, uint64_t);
static constexpr uint32_t HLCALL_HOSTCALL_ABI_VERSION = 1;
static constexpr uint32_t HLCALL_HOSTCALL_MAX_ARGS = 4;

enum HlHostCallType : uint32_t {
  HLCALL_TYPE_I32 = 1,
  HLCALL_TYPE_U64 = 2,
  HLCALL_TYPE_STRING = 3,
  HLCALL_TYPE_VECBYTES = 4,
};

struct hlcall_host_arg {
  uint32_t type;
  uint32_t reserved;
  uint64_t value;
  const void* data;
  uint64_t len;
};

struct hlcall_host_call {
  uint32_t version;
  uint32_t return_type;
  const char* function;
  uint64_t function_len;
  uint32_t arg_count;
  uint32_t reserved;
  hlcall_host_arg args[HLCALL_HOSTCALL_MAX_ARGS];
  void* output;
  uint64_t output_cap;
  uint64_t output_len;
  int32_t output_i32;
  uint32_t reserved2;
  uint64_t output_u64;
};

static constexpr unsigned long HLCALL_IOC_HOSTCALL = _IOWR('H', 3, struct hlcall_host_call);

static_assert(sizeof(hlcall_host_arg) == 32);
static_assert(offsetof(hlcall_host_arg, type) == 0);
static_assert(offsetof(hlcall_host_arg, value) == 8);
static_assert(offsetof(hlcall_host_arg, data) == 16);
static_assert(offsetof(hlcall_host_arg, len) == 24);
static_assert(sizeof(hlcall_host_call) == 200);
static_assert(offsetof(hlcall_host_call, function) == 8);
static_assert(offsetof(hlcall_host_call, args) == 32);
static_assert(offsetof(hlcall_host_call, output) == 160);
static_assert(offsetof(hlcall_host_call, output_i32) == 184);
static_assert(offsetof(hlcall_host_call, output_u64) == 192);

inline int callFd = -1;
inline int protocolOutputFd = STDOUT_FILENO;
inline uint8_t* callBuffer = nullptr;
inline size_t callBufferCapacity = 0;
inline constexpr size_t MAX_PROTOCOL_WRITE_BYTES = 1024;

inline hlcall_host_arg hostCallU64(uint64_t value) {
  return {
    .type = HLCALL_TYPE_U64,
    .reserved = 0,
    .value = value,
    .data = nullptr,
    .len = 0,
  };
}

inline hlcall_host_arg hostCallStringArg(kj::StringPtr value) {
  return {
    .type = HLCALL_TYPE_STRING,
    .reserved = 0,
    .value = 0,
    .data = value.begin(),
    .len = value.size(),
  };
}

inline hlcall_host_arg hostCallBytesArg(kj::ArrayPtr<const kj::byte> value) {
  return {
    .type = HLCALL_TYPE_VECBYTES,
    .reserved = 0,
    .value = 0,
    .data = value.begin(),
    .len = value.size(),
  };
}

inline void validateHostCall(const hlcall_host_call& call) {
  KJ_REQUIRE(callBufferCapacity > 0, "Hyperlight call device capacity is not initialized");
  KJ_REQUIRE(call.version == HLCALL_HOSTCALL_ABI_VERSION, "invalid Hyperlight host-call version");
  KJ_REQUIRE(call.function_len > 0 && call.function_len <= 128,
      "invalid Hyperlight host-call function name");
  KJ_REQUIRE(call.arg_count <= HLCALL_HOSTCALL_MAX_ARGS, "too many Hyperlight host-call arguments");
  size_t inputLength = call.function_len;
  KJ_REQUIRE(inputLength <= callBufferCapacity, "Hyperlight host-call function name is too large");
  for (size_t i = 0; i < call.arg_count; ++i) {
    KJ_REQUIRE(call.args[i].len <= callBufferCapacity - inputLength,
        "Hyperlight host-call arguments are too large");
    inputLength += call.args[i].len;
  }
  if (call.return_type == HLCALL_TYPE_STRING || call.return_type == HLCALL_TYPE_VECBYTES) {
    KJ_REQUIRE(call.output != nullptr && call.output_cap == callBufferCapacity,
        "Hyperlight host-call output buffer must match device capacity");
  } else {
    KJ_REQUIRE(call.output == nullptr && call.output_cap == 0,
        "scalar Hyperlight host call included an output buffer");
  }
}

inline void invokeHostCall(hlcall_host_call& call) {
  KJ_REQUIRE(callFd >= 0, "Hyperlight call device is not initialized");
  validateHostCall(call);
  if (ioctl(callFd, HLCALL_IOC_HOSTCALL, &call) < 0) {
    if (errno == ENOTTY) {
      KJ_FAIL_REQUIRE(
          "Hyperlight kernel does not support the guest userspace host-call ABI", strerror(errno));
    }
    KJ_FAIL_REQUIRE("Hyperlight host call failed", strerror(errno));
  }
  KJ_REQUIRE(call.output_len <= call.output_cap, "Hyperlight host call returned oversized output");
}

inline hlcall_host_call makeHostCall(
    kj::StringPtr function, uint32_t returnType, kj::ArrayPtr<const hlcall_host_arg> args) {
  hlcall_host_call call = {};
  call.version = HLCALL_HOSTCALL_ABI_VERSION;
  call.return_type = returnType;
  call.function = function.begin();
  call.function_len = function.size();
  call.arg_count = args.size();
  for (auto i: kj::indices(args)) {
    call.args[i] = args[i];
  }
  return call;
}

inline kj::String copyHostCallStringResult(kj::ArrayPtr<const char> output) {
  KJ_REQUIRE(memchr(output.begin(), '\0', output.size()) == nullptr,
      "Hyperlight host call returned a string containing NUL");
  auto result = kj::heapArray<char>(output.size() + 1);
  memcpy(result.begin(), output.begin(), output.size());
  result[output.size()] = '\0';
  return kj::String(kj::mv(result));
}

inline kj::String hostCallString(kj::StringPtr function, kj::ArrayPtr<const hlcall_host_arg> args) {
  KJ_REQUIRE(callBufferCapacity > 0, "Hyperlight call device capacity is not initialized");
  auto output = kj::heapArray<char>(callBufferCapacity + 1);
  auto call = makeHostCall(function, HLCALL_TYPE_STRING, args);
  call.output = output.begin();
  call.output_cap = callBufferCapacity;
  invokeHostCall(call);
  return copyHostCallStringResult(output.first(call.output_len));
}

inline kj::Array<kj::byte> hostCallBytes(
    kj::StringPtr function, kj::ArrayPtr<const hlcall_host_arg> args, size_t outputCapacity) {
  KJ_REQUIRE(callBufferCapacity > 0, "Hyperlight call device capacity is not initialized");
  KJ_REQUIRE(outputCapacity <= callBufferCapacity, "Hyperlight byte result capacity is too large");
  auto output = kj::heapArray<kj::byte>(callBufferCapacity);
  auto call = makeHostCall(function, HLCALL_TYPE_VECBYTES, args);
  call.output = output.begin();
  call.output_cap = callBufferCapacity;
  invokeHostCall(call);
  KJ_REQUIRE(call.output_len <= outputCapacity,
      "Hyperlight host call exceeded requested byte result size");
  auto result = kj::heapArray<kj::byte>(call.output_len);
  memcpy(result.begin(), output.begin(), call.output_len);
  return result;
}

inline int32_t hostCallI32(kj::StringPtr function, kj::ArrayPtr<const hlcall_host_arg> args) {
  auto call = makeHostCall(function, HLCALL_TYPE_I32, args);
  invokeHostCall(call);
  return call.output_i32;
}

// Hyperlight serializes (CallHead, Vec<WireValue>) with Postcard; keep this decoder aligned.
inline bool takeBytes(const uint8_t* buffer, size_t length, size_t& pos, size_t n, const uint8_t*& out) {
  if (pos > length || n > length - pos) return false;
  out = buffer + pos;
  pos += n;
  return true;
}

inline bool readVarUInt(const uint8_t* buffer, size_t length, size_t& pos, unsigned bits, uint64_t& value) {
  value = 0;
  for (unsigned shift = 0; shift < bits; shift += 7) {
    const uint8_t* p = nullptr;
    if (!takeBytes(buffer, length, pos, 1, p)) return false;
    auto byte = *p;
    if (bits - shift < 7 && byte >= (1u << (bits - shift))) return false;
    value |= static_cast<uint64_t>(byte & 0x7fu) << shift;
    if ((byte & 0x80u) == 0) return true;
  }
  return false;
}

inline bool readString(const uint8_t* buffer, size_t length, size_t& pos, kj::ArrayPtr<const char>& out) {
  uint64_t n = 0;
  if (!readVarUInt(buffer, length, pos, 64, n)) return false;
  if (n > static_cast<uint64_t>(SIZE_MAX)) return false;
  const uint8_t* p = nullptr;
  if (!takeBytes(buffer, length, pos, static_cast<size_t>(n), p)) return false;
  out = kj::arrayPtr(reinterpret_cast<const char*>(p), static_cast<size_t>(n));
  return true;
}

inline bool extractFunctionAndArg0(const uint8_t* buffer, size_t length,
    kj::Maybe<kj::ArrayPtr<const char>>& functionNameOut,
    kj::Maybe<kj::ArrayPtr<const char>>& arg0Out) {
  size_t pos = 0;
  kj::ArrayPtr<const char> name;
  if (!readString(buffer, length, pos, name)) return false;
  functionNameOut = name;

  const uint8_t* p = nullptr;
  if (!takeBytes(buffer, length, pos, 1, p) || *p != 0) return false; // host flag must be false

  uint64_t returnType = 0;
  if (!readVarUInt(buffer, length, pos, 32, returnType) || returnType > 10) return false;

  uint64_t count = 0;
  if (!readVarUInt(buffer, length, pos, 64, count)) return false;
  if (count > length - pos) return false;

  size_t external = 0;
  for (uint64_t i = 0; i < count; ++i) {
    uint64_t tag = 0;
    if (!readVarUInt(buffer, length, pos, 32, tag)) return false;
    switch (tag) {
      case 0:
      case 1: {
        uint64_t discard = 0;
        if (!readVarUInt(buffer, length, pos, 32, discard)) return false;
        break;
      }
      case 2:
      case 3: {
        uint64_t discard = 0;
        if (!readVarUInt(buffer, length, pos, 64, discard)) return false;
        break;
      }
      case 4: {
        if (!takeBytes(buffer, length, pos, 4, p)) return false;
        break;
      }
      case 5: {
        if (!takeBytes(buffer, length, pos, 8, p)) return false;
        break;
      }
      case 6: {
        kj::ArrayPtr<const char> s;
        if (!readString(buffer, length, pos, s)) return false;
        if (i == 0) arg0Out = s;
        break;
      }
      case 7: {
        if (!takeBytes(buffer, length, pos, 1, p) || *p > 1) return false;
        break;
      }
      case 8:
        break;
      case 9: {
        uint64_t bytes = 0;
        if (!readVarUInt(buffer, length, pos, 64, bytes)) return false;
        if (!takeBytes(buffer, length, pos, 1, p) || *p > 1) return false;
        if (bytes > length - external) return false;
        external += static_cast<size_t>(bytes);
        break;
      }
      default:
        return false;
    }
  }

  return external == length - pos;
}

inline kj::Maybe<kj::ArrayPtr<const char>> functionName(const uint8_t* buffer, size_t length) {
  kj::Maybe<kj::ArrayPtr<const char>> fn;
  kj::Maybe<kj::ArrayPtr<const char>> arg0;
  if (!extractFunctionAndArg0(buffer, length, fn, arg0)) return kj::none;
  return fn;
}

inline kj::Maybe<kj::ArrayPtr<const char>> firstStringArgument(
    const uint8_t* buffer, size_t length) {
  kj::Maybe<kj::ArrayPtr<const char>> fn;
  kj::Maybe<kj::ArrayPtr<const char>> arg0;
  if (!extractFunctionAndArg0(buffer, length, fn, arg0)) return kj::none;
  return arg0;
}

inline bool nameEquals(const uint8_t* buffer, size_t length, kj::StringPtr expected) {
  KJ_IF_SOME(name, functionName(buffer, length)) {
    return name == expected;
  }
  return false;
}

inline int initializeDriver() {
  uint64_t capacity = 0;
  callFd = open(CALL_DEVICE, O_RDWR | O_CLOEXEC);
  if (callFd < 0) return 1;
  if (ioctl(callFd, CALL_MAX_LENGTH, &capacity) < 0 || capacity == 0 || capacity > SIZE_MAX) {
    return 1;
  }
  callBuffer = static_cast<uint8_t*>(malloc(static_cast<size_t>(capacity)));
  if (callBuffer == nullptr) return 1;
  callBufferCapacity = static_cast<size_t>(capacity);
  return 0;
}

inline int isolateProtocolOutput() {
  protocolOutputFd = dup(STDOUT_FILENO);
  if (protocolOutputFd < 0) return 1;

  auto nullFd = open("/dev/null", O_WRONLY | O_CLOEXEC);
  if (nullFd >= 0) {
    if (dup2(nullFd, STDOUT_FILENO) < 0 || dup2(nullFd, STDERR_FILENO) < 0) {
      close(nullFd);
      return 1;
    }
    close(nullFd);
  } else {
    close(STDOUT_FILENO);
    close(STDERR_FILENO);
  }
  return 0;
}

template <typename Write>
inline int writeAllWith(int fd, kj::ArrayPtr<const char> data, Write&& writeFunction) {
  while (data.size() > 0) {
    auto writeSize = kj::min(data.size(), MAX_PROTOCOL_WRITE_BYTES);
    auto amount = writeFunction(fd, data.begin(), writeSize);
    if (amount < 0 && errno == EINTR) continue;
    if (amount <= 0 || static_cast<size_t>(amount) > writeSize) return -1;
    data = data.slice(static_cast<size_t>(amount));
  }
  return 0;
}

inline int writeAll(int fd, kj::ArrayPtr<const char> data) {
  return writeAllWith(
      fd, data, [](int fd, const void* buffer, size_t size) { return write(fd, buffer, size); });
}

[[noreturn]] inline void runDriver(DispatchFunction dispatch) {
  for (;;) {
    auto amount = read(callFd, callBuffer, callBufferCapacity);
    if (amount < 0) {
      if (errno == EINTR) continue;
      _exit(1);
    }
    if (amount == 0) continue;
    int32_t status = dispatch(callBuffer, static_cast<size_t>(amount));
    if (status != 0) {
      if (write(callFd, &status, sizeof(status)) < 0) _exit(1);
    }
  }
}

}  // namespace workerd::server::sandbox_executor
