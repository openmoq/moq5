# Changelog

All notable changes to MOQ5 are documented in this file. See
[Versioning and Compatibility](docs/versioning.md) for the `0.Y`
compatibility-line rules, SONAME conventions, and exclusions.

## [0.2.0-rc.1] - 2026-12-31

First tagged release of MOQ5 (`0.2.0`): a C11 Media over QUIC library, relay,
and multi-language binding set.

### Supported protocol drafts

- **Transport:** `draft-ietf-moq-transport` 16, 18, and 22 (default offers list
  `{22, 18, 16}` newest first). Draft-22 core, media, service, and relay paths
  are tested MOQ5-to-MOQ5, plus WebTransport subscribe and publish against
  Playa (`openmoq/moq-playa`, an independent TypeScript codebase with the same
  lead author) in Chrome and Firefox; FETCH/fills, updates, auth, datagrams,
  raw QUIC, and any third implementation have not been run cross-codebase, and
  Range Filters are not supported (`MAX_FILTER_RANGES = 0`). See
  [docs/conformance.md](docs/conformance.md).
- **Media:** `draft-ietf-moq-msf` 01 and 02; `draft-ietf-moq-loc` 01 (drafts 16
  and 18), 04, and 05 (draft 22); `draft-ietf-moq-cmsf` 01;
  `draft-einarsson-moq-locmaf` 01 (packaging `0.3`) and 02 (`0.4`);
  `draft-gregoire-moq-msfts` (MPEG-2 TS, format version 3).
- **WebTransport and relay extensions:** `draft-ietf-webtrans-http3` profiles
  `current` (draft 16), `d13_14_compat` (13/14), and opt-in
  `d02_rfc9297_compat` (02, over RFC 9297 datagrams for browsers) via `wtquic`;
  `draft-lcurley-moq-cluster` 01 in the relay libraries on draft-22 sessions;
  `draft-ietf-moq-c4m` 01 authorization action names on the relay auth hook.

### Components and platforms

- **Core (`moq::core`):** C11 sans-I/O MoQT session engine with zero external
  dependencies and caller-owned event loop and allocator (Linux, macOS,
  Windows, iOS, Android, WebAssembly/Emscripten).
- **Media (`media/`):** Sans-I/O parsers, validators, packagers, and playback
  engine for MSF/CMSF catalogs, RAW/LOC, CMAF, LOCMAF, MPEG-2 TS, and codec
  signaling (same platforms as core).
- **Service (`moq::service`):** Threaded client endpoint, media sender, media
  receiver, and optional media player (`MOQ_BUILD_PLAYBACK=ON`) handling
  connections, catalogs, track selection, and delivery (Linux, macOS, Windows,
  iOS, Android; experimental single-threaded Emscripten browser subset).
- **Relay (`moq::relay-core`, `moq::relay`, `moq5-relay`):** Sans-I/O
  forwarding engine, host-driven shard/session runtime, and standalone
  multi-draft relay command (MsQuic raw QUIC default, optional PicoQUIC raw
  listener, optional WTQuic WebTransport listener; Linux, macOS).
- **Bindings (`bindings/`):**
  - **C++20 (`moq::cpp`):** Header-only wrappers over core, optional media
    parsers, and opt-in `media_player.hpp` (Linux, macOS, Windows).
  - **Rust (`moq5-sys`, `moq5-core`, `moq5-media`, `moq5`):** Tiered crates
    linking an installed C SDK via `pkg-config`, optional `player` feature.
    `moq5-sys` and `moq5-core` are on crates.io; `moq5-media` and `moq5` come
    from the repository (Linux, macOS; Windows unrun).
  - **Swift (`MoQ`, `MoQMedia`, `MoQCatalog`, `MoQService`):** Swift 6 package
    with source-built core/media products and installed-SDK `MoQService` (macOS
    and Linux via `pkg-config`; iOS 16+ via xcframeworks).
  - **Python (`moq5`):** Synchronous endpoint, receiver, and sender foundation
    (`cp312-abi3`, CPython 3.12+; no asyncio, drain, or PyPI wheels yet; Linux,
    macOS).
  - **Kotlin / Android (`org.openmoq.moq5`):** Coroutine bindings over the
    service tier (Android API 21+, `arm64-v8a` and `x86_64`); builds and passes
    host tests, not yet published or device-qualified.

**Transport adapters (`adapters/`):**

| Adapter | Transport | Notes | Platforms |
| --- | --- | --- | --- |
| `picoquic` | Raw QUIC | Default native backend | Linux, macOS, Windows, iOS, Android |
| `msquic` | Raw QUIC | CMake-only for service | Linux, macOS, Windows |
| `mvfst` | Raw QUIC | CMake-only | Linux, macOS |
| `pico_wt` | WebTransport | Experimental | Linux, macOS, Windows |
| `wtquic-msquic` | WebTransport | Experimental | Linux, macOS, Windows |
| `proxygen` | WebTransport | Experimental, CMake-only; draft-22 unbuilt/unrun | Linux, macOS |
| `wasm_wt` | WebTransport | Experimental | Browsers (Emscripten) |
| `wtquic-network` | WebTransport | Packaged; currently refuses creation (`MOQ_ERR_UNSUPPORTED`) | macOS, iOS |

### Stability and compatibility

`0.2.x` is the compatibility line: patch releases (`0.2.Z`) preserve the C API,
C ABI, exported symbol lists, and every binding's public API; `0.3.0` starts a
new line and may break deliberately. Numeric identifiers (enums, error codes,
draft version numbers) are never reused.

Outside this promise:

- **Pre-release builds (`-dev`, `-rc`):** no compatibility guarantee.
- **Protocol drafts:** provisional; a minor release may remove a draft after
  notice in the preceding minor's changelog without breaking application ABI.
  Draft-specific wire codecs form a tooling tier following their draft.
- **Relay libraries (`libmoq5-relay-core`, `libmoq5-relay`):** API and layouts
  may change in any release; their SONAMEs pin the exact release.
- **Non-record builds and internal seams:** uninstalled/test-only hooks, and
  configurations outside `cmake/MoqReleaseConfiguration.cmake` (shared
  libraries, simulator, all media tiers, service, and PicoQUIC raw/WebTransport
  with OpenSSL).

### Depending on MOQ5

- **CMake:** `find_package(libmoq5 0.2.0 CONFIG REQUIRED COMPONENTS service)`
  and link `moq::service` (or `moq::core`, `moq::relay`, etc.).
  `SameMinorVersion` accepts `0.2.x` and rejects `0.3.0+`; pass `EXACT` to pin
  `moq::relay` at configure time.
- **pkg-config:** require `"libmoq5-service >= 0.2.0" "libmoq5-service < 0.3.0"`
  for service, `libmoq5-core` for the dependency-free core alone, `libmoq5` for
  the enabled-component aggregate, or `"libmoq5-relay = 0.2.0"` for exact-release
  relay pinning (`Version:` is numeric; full string in `moq_version_string`).
  Service builds enabling `mvfst`, `proxygen`, or direct `msquic` are CMake-only
  and do not install `libmoq5-service.pc`.
- **SONAME / install name:** line-stable shared libraries use
  `lib<name>.so.0.2` (Linux) and `lib<name>.0.2.dylib` (macOS);
  `libmoq5-relay-core` and `libmoq5-relay` use `lib<name>.so.0.2.0` /
  `lib<name>.0.2.0.dylib`. Windows DLLs and Android libraries are unversioned.
- **Patched PicoQUIC and picotls:** native PicoQUIC builds require pinned,
  patched trees prepared with `scripts/setup_picoquic_deps.sh`, applying 13
  patches from `patches/picoquic/series` to picoquic and 2 patches from
  `patches/picotls/series` to picotls (via `scripts/provider_patches.sh`).
  Installing MOQ5 installs what it links from them, so the source trees may go
  afterwards. A distribution that packages picotls itself configures with
  `-DMOQ_INSTALL_PICOTLS=OFF`.
  `moq5-relay` builds use `scripts/setup_msquic_deps.sh` (pinned MsQuic 2.5.9)
  and optionally `scripts/setup_wtquic_deps.sh`.

### Known limits

- **End-of-broadcast settle window:** after a media sender ends a track or
  broadcast (`end_track`, `complete`, `unpublish`), `moq_endpoint_drain` holds
  success for 250 ms after transport flush; a peer more than 250 ms behind can
  still lose the end of a broadcast on close.
- **`moq_endpoint_drain` backends:** supported on `picoquic`, `pico_wt`,
  `msquic`, and `wtquic-msquic`; returns `MOQ_ERR_UNSUPPORTED` on `mvfst`,
  `proxygen`, browsers (`wasm_wt`), and `wtquic-network`.
- **Browsers with `moq5-relay`:** browsers need
  `webtransport.profile: "d02_rfc9297_compat"` and an explicit `origin_policy`
  on the relay's WebTransport listener; Chrome and Firefox do not connect under
  the default `current` or `d13_14_compat` profiles.
- **Relay subgroups per group:** Objects of a group's subgroups beyond 256 are
  not forwarded, and count in `moqrelay_ingest_refusals_total`. Raise the limit
  with `budgets.log_max_subgroups` in the `moq5-relay` configuration.
- **Relay catch-up room:** cached Objects served to fills and standalone
  FETCHes pass through one pool per shard (9 MiB by default, scaling with the
  per-track log budget). A viewer that stops reading keeps its pending Object
  there until it cancels or disconnects; meanwhile others wait up to their
  deadline and may receive a Timed-Out gap.
- **Host names with several addresses:** the PicoQUIC clients (`picoquic` and
  `pico_wt`) try only the first address returned, so `localhost` may not reach
  a server on `127.0.0.1`.
- **Relay unannounced `PUBLISH` across listeners:** shards mirror
  `PUBLISH_NAMESPACE` announcements only, so a track published without
  `PUBLISH_NAMESPACE` is not found from another shard (including the relay's
  other listener).
- **Other limits:** `moq_media_receiver` refuses `MSF_COMPRESSION` (GZIP)
  payloads rather than decompressing them; `moq5-relay` does not implement
  draft-22 Range Filters or cluster peer dialing/configuration; Kotlin/Android
  device playback and the browser backend are not yet fully qualified.

### Contributors

Thanks to the contributors whose work is part of this release: Gastón Bogarín,
Gwendal Simon, Joaquin Bartaburu, Kevin Rocard, Mathew C, nattergabriel, Paul
Gregoire, santi.ferreiro, skaspi3, Vitor Azevedo, Vojtech Zalesky, and Zac
Shenker.
