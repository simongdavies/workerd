use anyhow::{Result, bail};
use serde::Deserialize;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub(super) name: String,
    kind: Kind,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Kv,
    Cache,
    D1,
    DurableObject,
}

impl Kind {
    fn accepts(self, operation: &str) -> bool {
        match self {
            Self::Kv => matches!(operation, "kv_get" | "kv_put" | "kv_delete" | "kv_list"),
            Self::Cache => matches!(operation, "cache_match" | "cache_put" | "cache_delete"),
            Self::D1 => operation == "d1_batch",
            Self::DurableObject => matches!(
                operation,
                "do_deliver"
                    | "do_alarm"
                    | "do_storage_get"
                    | "do_storage_put"
                    | "do_storage_delete"
                    | "do_storage_list"
                    | "do_set_alarm"
                    | "do_delete_alarm"
                    | "do_passivate"
            ),
        }
    }
}

impl Binding {
    pub(super) fn service_name(&self) -> String {
        format!("demo-logical-{}", self.name)
    }
}

pub(super) fn validate_bindings(bindings: &[Binding]) -> Result<()> {
    if bindings.is_empty()
        || bindings.len() > 32
        || bindings
            .iter()
            .any(|binding| !super::identifier_is_valid(&binding.name, 64))
        || bindings.windows(2).any(|pair| pair[0].name >= pair[1].name)
    {
        bail!("invalid or unordered logical binding manifest");
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(super) fn install(executor: &mut crate::Executor, bindings: Vec<Binding>) -> Result<()> {
    if bindings
        .iter()
        .any(|binding| executor.channels.contains_key(&binding.service_name()))
    {
        bail!("demo logical binding collides with an existing channel");
    }
    if !bindings.is_empty() {
        let broker = std::rc::Rc::new(transport::Broker::open()?);
        for binding in bindings {
            executor.channels.insert(
                binding.service_name(),
                std::rc::Rc::new(transport::LogicalChannel {
                    binding,
                    broker: broker.clone(),
                }),
            );
        }
    }
    Ok(())
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
pub(super) mod transport {
    use std::fs::File;
    use std::io;
    use std::os::fd::AsRawFd;
    use std::pin::Pin;
    use std::rc::Rc;
    use std::time::SystemTime;

    use anyhow::{Context, Result, bail};
    use kj::http::{
        ConnectResponse, ConnectSettings, HeaderId, HeadersRef, Method, Service, ServiceResponse,
        ServiceResult,
    };
    use kj::io::{AsyncInputStream, AsyncIoStream};
    use kj_rs::KjOwn;
    use serde::Deserialize;
    use worker::Interface;
    use workerd_server::channels::{
        Channel, PendingToken, RequestMetadata, TokenUsage, WorkerInterface,
    };

    use super::Binding;

    const MAX_ENVELOPE_BYTES: usize = 60 * 1024;
    const HOSTCALL_IOCTL: libc::c_ulong = 0xc0c8_4803;

    #[derive(Clone, Copy)]
    #[repr(u32)]
    pub(in crate::demo) enum HostType {
        I32 = 1,
        U64 = 2,
        String = 3,
        Bytes = 4,
    }

    pub(in crate::demo) enum Arg<'a> {
        U64(u64),
        String(&'a [u8]),
        Bytes(&'a [u8]),
    }

    #[derive(Clone, Copy, Default)]
    #[repr(C)]
    struct HostArg {
        kind: u32,
        reserved: u32,
        value: u64,
        data: *const u8,
        len: u64,
    }

    #[repr(C)]
    struct HostCall {
        version: u32,
        return_type: u32,
        function: *const u8,
        function_len: u64,
        arg_count: u32,
        reserved: u32,
        args: [HostArg; 4],
        output: *mut u8,
        output_cap: u64,
        output_len: u64,
        output_i32: i32,
        reserved2: u32,
        output_u64: u64,
    }

    const _: () = assert!(size_of::<HostCall>() == 200);

    pub(in crate::demo) struct Broker {
        file: File,
        capacity: usize,
    }

    impl Broker {
        #[expect(
            unsafe_code,
            reason = "reads the call-device capacity with the MAXLEN ioctl"
        )]
        pub(in crate::demo) fn open() -> Result<Self> {
            let file = File::options().read(true).write(true).open("/dev/hlcall")?;
            let mut capacity = 0_u64;
            // SAFETY: the descriptor remains live and this ioctl writes one u64.
            if unsafe { libc::ioctl(file.as_raw_fd(), 0x8008_4801, &raw mut capacity) } < 0 {
                return Err(io::Error::last_os_error()).context("reading host-call capacity");
            }
            let capacity = usize::try_from(capacity)?;
            if capacity == 0 || capacity > 1024 * 1024 {
                bail!("invalid demo host-call capacity");
            }
            Ok(Self { file, capacity })
        }

        fn invoke(&self, input: &[u8]) -> Result<Vec<u8>> {
            self.call_bytes(
                "WorkerdLogicalServiceV1Invoke",
                HostType::String,
                &[Arg::String(input)],
                MAX_ENVELOPE_BYTES,
            )
        }

        pub(in crate::demo) fn call_bytes(
            &self,
            name: &str,
            kind: HostType,
            args: &[Arg<'_>],
            limit: usize,
        ) -> Result<Vec<u8>> {
            // The typed ioctl requires an output buffer matching the device capacity.
            let mut reply = vec![0; self.capacity];
            let call = self.call(name, kind, args, &mut reply)?;
            let length = usize::try_from(call.output_len)?;
            if length > reply.len() || length > limit {
                bail!("demo host-call reply exceeds the output limit");
            }
            reply.truncate(length);
            Ok(reply)
        }

        pub(in crate::demo) fn call_i32(&self, name: &str, args: &[Arg<'_>]) -> Result<i32> {
            Ok(self.call(name, HostType::I32, args, &mut [])?.output_i32)
        }

        #[expect(unsafe_code, reason = "passes a typed request to the call device")]
        fn call(
            &self,
            name: &str,
            kind: HostType,
            input: &[Arg<'_>],
            reply: &mut [u8],
        ) -> Result<HostCall> {
            let mut args = [HostArg::default(); 4];
            if input.len() > args.len() {
                bail!("too many demo host-call arguments");
            }
            for (slot, arg) in args.iter_mut().zip(input) {
                let (kind, bytes) = match arg {
                    Arg::U64(value) => {
                        slot.kind = HostType::U64 as u32;
                        slot.value = *value;
                        continue;
                    }
                    Arg::String(bytes) => (HostType::String, *bytes),
                    Arg::Bytes(bytes) => (HostType::Bytes, *bytes),
                };
                slot.kind = kind as u32;
                slot.data = bytes.as_ptr();
                slot.len = bytes.len() as u64;
            }
            let mut call = HostCall {
                version: 1,
                return_type: kind as u32,
                function: name.as_ptr(),
                function_len: name.len() as u64,
                arg_count: input.len() as u32,
                reserved: 0,
                args,
                output: if reply.is_empty() {
                    std::ptr::null_mut()
                } else {
                    reply.as_mut_ptr()
                },
                output_cap: reply.len() as u64,
                output_len: 0,
                output_i32: 0,
                reserved2: 0,
                output_u64: 0,
            };
            // SAFETY: the ABI struct and its input and output buffers remain live
            // until the synchronous ioctl returns; the output cap is the buffer length.
            if unsafe { libc::ioctl(self.file.as_raw_fd(), HOSTCALL_IOCTL, &raw mut call) } < 0 {
                return Err(io::Error::last_os_error()).with_context(|| format!("calling {name}"));
            }
            Ok(call)
        }
    }

    #[derive(Deserialize)]
    struct Request<'a> {
        version: u16,
        request_id: &'a str,
        binding: &'a str,
        operation: Operation<'a>,
    }

    #[derive(Deserialize)]
    struct Operation<'a> {
        kind: &'a str,
    }

    #[derive(Deserialize)]
    struct Reply<'a> {
        version: u16,
        request_id: &'a str,
    }

    pub(super) struct LogicalChannel {
        pub(super) binding: Binding,
        pub(super) broker: Rc<Broker>,
    }

    impl Channel for LogicalChannel {
        fn start_request(
            &self,
            _: KjOwn<RequestMetadata>,
        ) -> workerd_server::Result<KjOwn<WorkerInterface>> {
            Ok(Self {
                binding: self.binding.clone(),
                broker: self.broker.clone(),
            }
            .into_kj())
        }

        fn token(&self, _: TokenUsage) -> workerd_server::Result<KjOwn<PendingToken>> {
            Err(kj::failed!("logical demo bindings cannot be transferred"))
        }
    }

    #[async_trait::async_trait(?Send)]
    impl Service for LogicalChannel {
        async fn request<'a>(
            &'a mut self,
            method: Method,
            _url: &'a [u8],
            headers: HeadersRef<'a>,
            body: Pin<&'a mut AsyncInputStream>,
            response: ServiceResponse<'a>,
        ) -> ServiceResult {
            if method != Method::POST {
                return Err(kj::failed!("logical demo bindings only accept POST").into());
            }
            let mut input = vec![0; MAX_ENVELOPE_BYTES + 1];
            let count = body.try_read(&mut input, MAX_ENVELOPE_BYTES + 1).await?;
            if count > MAX_ENVELOPE_BYTES {
                return Err(kj::failed!("logical demo request exceeds the envelope limit").into());
            }
            let input = &input[..count];
            let request: Request<'_> = serde_json::from_slice(input)
                .map_err(|error| kj::failed!("invalid logical demo request: {error}"))?;
            if request.version != 2
                || request.binding != self.binding.name
                || !self.binding.kind.accepts(request.operation.kind)
            {
                return Err(kj::failed!("logical demo request does not match its binding").into());
            }
            let reply = self
                .broker
                .invoke(input)
                .map_err(|error| kj::failed!("logical broker call failed: {error:#}"))?;
            let envelope: Reply<'_> = serde_json::from_slice(&reply)
                .map_err(|error| kj::failed!("invalid logical broker reply: {error}"))?;
            if envelope.version != 2 || envelope.request_id != request.request_id {
                return Err(kj::failed!("logical broker reply does not match the request").into());
            }
            let mut headers = headers.clone_shallow();
            headers.clear();
            headers.set(HeaderId::CONTENT_TYPE, "application/json");
            response
                .send(200, "OK", &headers, Some(reply.len() as u64))?
                .write(&reply)
                .await?;
            Ok(())
        }

        async fn connect<'a>(
            &'a mut self,
            _host: &'a [u8],
            _headers: HeadersRef<'a>,
            _connection: Pin<&'a mut AsyncIoStream>,
            _response: ConnectResponse<'a>,
            _settings: ConnectSettings<'a>,
        ) -> ServiceResult {
            Err(kj::not_implemented!("logical demo binding connect").into())
        }
    }

    #[async_trait::async_trait(?Send)]
    impl Interface for LogicalChannel {
        async fn run_scheduled(
            &mut self,
            _: &SystemTime,
            _: &str,
        ) -> worker::Result<worker::ScheduledResult> {
            Err(kj::not_implemented!("logical demo binding scheduled event").into())
        }

        async fn run_alarm(
            &mut self,
            _: &SystemTime,
            _: u32,
        ) -> worker::Result<worker::AlarmResult> {
            Err(kj::not_implemented!("logical demo binding alarm").into())
        }
    }
}
