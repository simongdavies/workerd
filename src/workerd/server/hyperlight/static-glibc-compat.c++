// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#include <errno.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

extern "C" int __xmknodat(
    int version, int directoryFd, const char* path, mode_t mode, dev_t* device) {
  if (version != _MKNOD_VER) {
    errno = EINVAL;
    return -1;
  }
  return static_cast<int>(syscall(SYS_mknodat, directoryFd, path, mode, *device));
}
