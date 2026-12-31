# moq5-core

A safe Rust API for the sans-I/O core of libmoq, the MOQ5 Media over QUIC
library.

The core tier holds no socket, thread or clock. A consumer that owns its
transport drives a session through this crate and takes on the host
contract the core documents: feeding input, draining actions and events,
custody of refused input, and time. Media applications normally use the
service crate, [`moq5`](https://github.com/openmoq/moq5/tree/main/bindings/rust/moq5)
(from the repository), which re-exports the shared names below.

The vocabulary every tier shares lives here:

- `Buffer`: an exclusively owned libmoq refcounted buffer; it moves between
  threads and is never shared, and a slice consumes it. One adopted from
  native code (`Buffer::from_raw`, `Buffer::wrap_raw`) must bring an
  ownership graph, allocators and release callbacks valid on whichever
  thread drops it; the safe constructors always do.
- `Error` and `Result`: every libmoq result code by name, an unknown code
  kept as it is.
- `Namespace`: a track namespace of non-empty byte parts. The root has zero
  parts (`Namespace::root()`, or an empty parts list); the text form has no
  spelling for it, so `Namespace::parse("")` is an error. Where a draft
  cannot carry the root (draft 16 requires a part), the operation refuses
  it, not the constructor.
- `Version`, `Location`, `LocationFilter`, `GroupOrder` and `ObjectStatus`:
  protocol values in their native domain (`ObjectStatus` is the semantic
  `MOQ_OBJECT_*` status libmoq reports, not a draft's wire code).

Each converts to and from its raw form through narrow, documented methods
(`as_raw`/`from_raw`, `code`/`from_code`): producing a raw value is safe,
and a conversion that reads through a raw value's pointers is `unsafe`,
with the caller's obligations stated. The raw C API is re-exported as
`moq5_core::sys` (the `moq5-sys` crate with its default, core-only
features).

The session itself, `Session` (created with `Session::try_new`), has no
thread affinity: it is `Send` and may move between threads between calls,
and `!Sync`, so one thread calls into it at a time. What it lends borrows it
and stays with it, and payloads leave it only as copies. Its module
documentation states the host contract, the
request families and which of a record's views a scoped thread may read.

## Linking

This crate links an installed MOQ5 C library on its own compatibility line
(`0.2.x` for `0.2.0`); it does not build the C library. Building the C core
needs only a C compiler and CMake. Building this Rust crate also needs
`pkg-config` and `libclang` (for `bindgen`).

From a checkout of [the repository](https://github.com/openmoq/moq5) at a
release tag on the same compatibility line (for example, `v0.2.0` for
`0.2.0`):

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON \
  -DMOQ_BUILD_TESTS=OFF -DCMAKE_INSTALL_PREFIX="$HOME/moq5"
cmake --build build && cmake --install build
```

Then, in your Rust project:

```sh
MOQ_PREFIX="$HOME/moq5" cargo build
```

A program linked against a shared `libmoq5-core` finds it at run time through
the system loader path (`LD_LIBRARY_PATH` on Linux, `DYLD_LIBRARY_PATH` on
macOS, or `ldconfig` after installing under `/usr/local`) or an rpath. To
link the core statically instead (no runtime loader path needed), omit
`-DBUILD_SHARED_LIBS=ON` (and add `-DCMAKE_POSITION_INDEPENDENT_CODE=ON` when
linking into a PIE executable or shared library).

With only this crate in a dependency graph, `moq5-sys` probes
`libmoq5-core.pc` and links the core library alone, without media, service,
or transport libraries. See
[`moq5-sys`](https://crates.io/crates/moq5-sys) for the tier features,
static/shared selection, and cross builds.

## License

Apache-2.0
