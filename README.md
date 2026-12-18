# MOQ5

**A fast C library for Media over QUIC.**

MOQ5 sends and receives live audio and video over QUIC and WebTransport,
with bindings for C++, Rust, Swift, Python and Kotlin/Android. It implements
the IETF
[Media over QUIC](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/)
publish/subscribe protocol.

MOQ5 handles connections, catalogs, track selection and delivery. Your
application keeps its encoders, decoders and rendering code.

[Get started](examples/service/README.md#quick-start)
· [Documentation](docs/README.md)
· [Examples](examples)
· [Benchmarks](benchmarks/README.md)

## Media APIs

### Send media

Create an endpoint and a sender, describe your tracks, then write encoded
media. MOQ5 publishes the catalog and manages delivery.

[Sender example](examples/service/media_send.c)
· [Build and run](examples/service/README.md#quick-start)

### Receive media

A receiver discovers tracks from the catalog. Subscribe to everything or pick
the tracks you want, then poll media objects and release their buffers when
you're done.

[Receiver example](examples/service/media_receive.c)

### Feed a player

The player API handles track selection, decode order, gaps and timing for
RAW/LOC video and Opus or AAC-LC audio. Your application does the decoding,
rendering and audio output.

[Player guide](docs/media-player.md)
· [Swift player example](bindings/swift/Examples/SimplePlayer/README.md)

## Bindings

| Language | Start here |
| --- | --- |
| C | [Media service examples](examples/service/README.md#quick-start) |
| C++20 | [C++ bindings](bindings/cpp) |
| Rust | [Rust bindings](bindings/rust/README.md) |
| Swift | [Swift package](bindings/swift) |
| Python | [Python bindings](bindings/python/README.md) |
| Kotlin / Android | [Kotlin bindings and samples](bindings/kotlin/README.md) |

Rust applications normally use `moq5` for endpoints, senders, receivers and
the optional `player` feature. `moq5-core` exposes the sans-I/O session for
applications that own their transport; `moq5-media` provides media parsers.
`moq5-sys` supplies raw bindings selected by tier. The crates link against
an installed C SDK.

The Kotlin coroutine bindings are not yet published as an Android release;
A/V playback and on-device acceptance are not yet qualified.

## Build and integrate

Follow the [service build guide](examples/service/README.md#quick-start)
to build and install the library with your chosen transport. A CMake
application then links the service component:

```cmake
find_package(libmoq5 CONFIG REQUIRED COMPONENTS service)
target_link_libraries(my_app PRIVATE moq::service)
```

The installed service package carries its configured transport dependencies.

## Under the hood

The protocol core is a C11 state machine with no sockets, threads or external
dependencies. It runs in the caller's event loop and uses the allocator you
provide, so you can use it directly if you already have a transport. Buffer
ownership, queue limits and backpressure are explicit throughout.

- MoQT drafts 16, 18 and 22.
- QUIC through picoquic, MsQuic or mvfst.
- WebTransport through picoquic, wtquic over MsQuic, proxygen, or the
  experimental [browser backend](examples/browser).
- MSF catalogs and RAW/LOC, CMAF, LOCMAF and MPEG-TS media.

See the [architecture](docs/architecture.md) and
[transport guide](docs/transport-integration-guide.md) for backend
capabilities and build requirements.

## Versioning

Before 1.0, each `0.Y` minor release is a compatibility line: patch releases
(`0.Y.Z`) keep the C API, C ABI and every binding's public API unchanged, while
a new `0.Y` minor may break compatibility deliberately. Pin the 0.2 line with
`>= 0.2.0, < 0.3.0` in pkg-config or `find_package(libmoq5 0.2.0 CONFIG ...)`
in CMake. See [Versioning and compatibility](docs/versioning.md) for SONAME,
artifact and protocol-draft details.

## Status and contributions

MOQ5 is pre-1.0, and its APIs are still evolving. See the
[protocol status](docs/conformance.md) for coverage and limitations, and the
[track metadata migration notes](docs/integration-patterns.md#track-metadata-migration)
when upgrading from earlier builds.

If you're building with MOQ5, we'd like to hear about it. To report a bug,
[open an issue](https://github.com/openmoq/moq5/issues); a small reproducer,
plus the backend and protocol draft you used, helps a lot.

Created and maintained by Raymond Lucke, with contributions from the
[Red5](https://www.red5.net/) team and our
[contributors](https://github.com/openmoq/moq5/graphs/contributors).
Licensed under [Apache-2.0](LICENSE.txt).
