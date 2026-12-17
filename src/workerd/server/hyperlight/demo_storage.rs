#![allow(
    unsafe_code,
    reason = "contains a cxx bridge, which expands to unsafe FFI glue"
)]

use anyhow::{Result, bail};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Mount {
    name: String,
    mode: Mode,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Ro,
    Rw,
}

pub(super) fn validate(mounts: Vec<Mount>) -> Result<Vec<bridge::StorageMount>> {
    if mounts.len() > 8 {
        bail!("too many demo storage bindings");
    }
    let mut validated = Vec::<bridge::StorageMount>::with_capacity(mounts.len());
    for Mount { name, mode } in mounts {
        if name.len() > 32
            || !name.as_bytes().first().is_some_and(u8::is_ascii_lowercase)
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || validated
                .last()
                .is_some_and(|previous| previous.name >= name)
        {
            bail!("invalid or unordered demo storage binding");
        }
        validated.push(bridge::StorageMount {
            name,
            writable: matches!(mode, Mode::Rw),
        });
    }
    Ok(validated)
}

#[cxx::bridge(namespace = "workerd::server::hyperlight")]
pub(super) mod bridge {
    #[derive(Debug)]
    struct StorageMount {
        name: String,
        writable: bool,
    }

    #[namespace = "workerd::server"]
    unsafe extern "C++" {
        include!("workerd/server/server/bridge.rs.h");
        type WorkerFactory = workerd_server::bridge::ffi::WorkerFactory;
    }

    unsafe extern "C++" {
        include!("workerd/server/hyperlight/demo-host-fs.h");
        fn install_demo_storage(factory: &WorkerFactory, mounts: &[StorageMount]) -> Result<()>;
    }
}
