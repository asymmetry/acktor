# Acktor Repository Guide

## Workspace Layout

```
acktor/                  # workspace root
├── acktor/              # main library crate (published)
│   ├── src/
│   │   ├── lib.rs
│   │   ├── actor[.rs|/]       # actor trait, execution context trait, lifecycle hooks, identifier
│   │   ├── context.rs         # default actor context implementation
│   │   ├── drain.rs           # opt-in mailbox draining for Context and CronContext
│   │   ├── message[.rs|/]     # message + handler + response traits and helper result types
│   │   ├── address[.rs|/]     # actor handles, type-erased recipients, mailbox, send permits
│   │   ├── envelope[.rs|/]    # type-erased message envelope dispatched into the mailbox
│   │   ├── channel[.rs|/]     # underlying mailbox and one-shot response channels
│   │   ├── codec[.rs|/]       # wire-format encode/decode for IPC messages (feature: ipc)
│   │   ├── error[.rs|/]       # framework-wide error types and reporting
│   │   ├── stable_type_id.rs  # compilation-stable type identifier (feature: identifier)
│   │   ├── cron.rs            # CronActor trait and CronContext for periodic tasks (feature: cron)
│   │   ├── observer.rs        # observer / subject pattern over actors (feature: observer)
│   │   ├── supervisor.rs      # supervision events and supervisor wiring
│   │   ├── signal.rs          # built-in stop / terminate control message
│   │   └── utils[.rs|/]       # internal helpers shared across modules
│   ├── examples/              # ring
│   └── tests/                 # integration tests, some gated by required-features
├── acktor-derive/       # proc-macro crate: Message, MessageResponse, StableId, MessageId,
│                        # Encode, Decode, RemoteAddressable derives + #[remote] attribute
├── acktor-ipc/          # interprocess communication
│   ├── src/
│   │   ├── lib.rs
│   │   ├── node[.rs|/]        # top-level actor that owns listeners, sessions, and remote registries
│   │   ├── session[.rs|/]     # per-connection actor that mediates traffic over one IPC connection
│   │   ├── remote[.rs|/]      # registries/factories for remote-addressable & remote-spawnable actors (traits themselves live in `acktor`)
│   │   ├── ipc_method[.rs|/]  # IPC transport abstraction with pipe and websocket backends
│   │   ├── actor_ref.rs       # handle to an actor spawned on a remote node
│   │   ├── double_map[.rs|/]  # bi-keyed map used for indexing sessions
│   │   └── error.rs           # IPC-layer error types
│   ├── examples/              # pingpong
│   └── tests/                 # feature-gated integration tests and a shared helper module
├── acktor-ipc-proto/    # prost-generated IPC wire protocol + helpers
└── ipc-proto-gen/       # standalone build script that regenerates the prost code (excluded from workspace)
```

## Build & Test Commands

```sh
# Test
RUSTFLAGS="--cfg tokio_unstable" cargo test --all-features --workspace

# Lint
RUSTFLAGS="--cfg tokio_unstable" cargo clippy --all-features --workspace -- -D warnings

# Format check
cargo fmt --all -- --check

# Build docs (requires nightly for docsrs attrs)
RUSTFLAGS="--cfg tokio_unstable" RUSTDOCFLAGS="--cfg docsrs" cargo +nightly doc --all-features --workspace --no-deps

# Build
RUSTFLAGS="--cfg tokio_unstable" cargo build --workspace --all-features
```

## Key Design Decisions

- The workspace uses Rust edition 2024 and declares an MSRV of 1.91. Async trait methods use return-position `impl Trait` in traits (RPITIT).
- Set `type Context = Context<Self>` in an `Actor` implementation to use the standard context. Use `Context<Self, Drainable>` to opt into mailbox draining.
- `Actor::start(label)` and `Actor::create(label, f)` return `Result<(Address<Self>, JoinHandle<()>), Self::Error>`.
- `Address<A>` is a public struct wrapping a private enum with a `Local` variant and an IPC-gated `Remote` variant.
- `Recipient<M, EP>` is a type-erased sender for one message type `M`. It can wrap an actor address or, for messages with a unit result, send to a standalone channel.
- Local sends use an `Envelope<A>` mailbox channel, with `EnvelopeProxy` handling type erasure. Remote sends encode the message and send a `BinaryMessage` through the IPC proxy.
- Default mailbox capacity is 8 (`DEFAULT_MAILBOX_CAPACITY`).
- The default `ActorContext` lifecycle catches and rethrows `pre_start` panics to the caller of `start` or `create`. It catches panics raised while polling the `post_start`, `run_loop`, and `post_stop` futures and attempts to send `SupervisionEvent::Panicked`. The event can be dropped if the supervisor's mailbox is full or closed. A synchronous panic while constructing one of those futures can unwind the task before supervision is notified.

## Feature Flags

### `acktor`

Defaults: `derive`, `observer`, `cron`.

| Feature              | Purpose                                                         |
| -------------------- | --------------------------------------------------------------- |
| `derive`             | Enables macro re-exports from `acktor-derive`.                  |
| `observer`           | Enables the observer module.                                    |
| `cron`               | Enables the cron module.                                        |
| `identifier`         | Enables stable type identifiers.                                |
| `ipc`                | Enables IPC support (codec module, remote addressing).          |
| `prost-codec`        | Use an all-prost primitive codec instead of the zerocopy mix.   |
| `bottleneck-warning` | Logs when an observer's mailbox is full.                        |
| `tokio-tracing`      | Names actor tasks for `tokio-console` (needs `tokio_unstable`). |

With `derive` enabled, `acktor` re-exports `Message` and `MessageResponse`. Add `identifier` for `StableId` and `MessageId`. Add `ipc` for `RemoteAddressable`, `#[remote]`, and `Encode` and `Decode` under `acktor::codec`.

### `acktor-derive`

Defaults: none. The `ipc` feature enables the IPC-related derives (`Encode`, `Decode`, `RemoteAddressable`, `#[remote]`).

### `acktor-ipc`

Defaults: `derive`.

| Feature     | Purpose                                        |
| ----------- | ---------------------------------------------- |
| `derive`    | Re-exports the `#[remote]` attribute macro.    |
| `pipe`      | Pipe transport (Unix sockets / Windows pipes). |
| `websocket` | WebSocket transport.                           |

### `acktor-ipc-proto`

The crate has no default features. The `adaptor` feature enables `ActorAdaptor` for communicating with remote actors, primarily from WebAssembly environments.

## Derive Macros (`acktor_derive`)

Always available: `Message` (requires `#[result_type(T)]`), `MessageResponse`, `StableId`, `MessageId` (optional `#[custom_id(u64)]`).

IPC-gated: `Encode`, `Decode` (both share `#[codec(prost|serde_json|zerocopy|rkyv)]` with optional bridge type), `RemoteAddressable` (requires `#[message(M1, M2, ...)]`), and the `#[remote]` attribute macro that overrides `Actor::remote_mailbox` on the `impl Actor for ...` block.
