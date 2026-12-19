# Versioning and Compatibility

MOQ5 uses a single version number (`MAJOR.MINOR.PATCH`) across every shipped
component: the C libraries, every language binding, every Rust crate, and the
git release tag (`vMAJOR.MINOR.PATCH`). The single source of truth is
`core/include/moq/version.h`.

## Compatibility line

- **Before 1.0, `0.Y` is the compatibility line.** Within a `0.Y` line, the C
  API, the C ABI, and every binding's public API hold: `0.2.0` and `0.2.3` are
  interchangeable at compile time and link time.
- **Patch releases (`0.Y.Z`)** add or remove no exported symbol, change no
  public type's layout, and change no binding's public API.
- **New `0.Y` minors** start a new compatibility line. Before 1.0, both
  additive and breaking changes take the next minor (`0.(Y+1).0`). Across lines
  there is no compatibility promise; breaking changes are deliberate and each
  break is listed in the changelog.
- **From 1.0, `MAJOR` is the compatibility line.** Additive changes ship in
  `X.(Y+1).0` within the line; breaking changes take `(X+1).0.0`.
- **Numeric identifiers are never reused.** Enum values, kinds, error codes,
  and protocol draft version numbers are never reassigned across lines; removal
  leaves a hole.
- **Pre-release builds (`-dev`, `-rc.N`)** carry no compatibility promise, even
  though they share the SONAME and numeric version of the release they lead to.

## How the line appears in artifacts

| Artifact | Before 1.0 (`0.Y.Z`) | From 1.0 (`X.Y.Z`) |
| --- | --- | --- |
| Linux shared library SONAME | `lib<name>.so.0.Y` (file `.so.0.Y.Z`) | `lib<name>.so.X` (file `.so.X.Y.Z`) |
| Linux relay SONAME (`libmoq5-relay{,-core}`) | `lib<name>.so.0.Y.Z` (file itself, no line link) | `lib<name>.so.X.Y.Z` (file itself) |
| macOS install name / Mach-O versions | `lib<name>.0.Y.dylib`, compat `0.Y`, current `0.Y.Z` | `lib<name>.X.dylib`, compat `X`, current `X.Y.Z` |
| macOS relay install name (`libmoq5-relay{,-core}`) | `lib<name>.0.Y.Z.dylib`, compat/current `0.Y.Z` | `lib<name>.X.Y.Z.dylib`, compat/current `X.Y.Z` |
| CMake package (`libmoq5ConfigVersion.cmake`) | `SameMinorVersion` against `0.Y.Z` | `SameMajorVersion` against `X.Y.Z` |
| pkg-config `Version:` | Numeric `0.Y.Z` (even during `-dev` / `-rc`) | Numeric `X.Y.Z` |
| pkg-config `moq_version_string` variable | Full string, e.g. `0.2.0` or `0.2.0-dev` | Full string |

Windows DLLs and Android do not use versioned SONAMEs.

At compile time and runtime, `<moq/version.h>` exposes `MOQ_VERSION_MAJOR`,
`MOQ_VERSION_MINOR`, `MOQ_VERSION_PATCH`, `MOQ_VERSION_NUMBER`
(`MAJOR * 10000 + MINOR * 100 + PATCH`), `MOQ_VERSION_STRING`, and the exported
functions `moq_version_number()` and `moq_version_string()`.

## Pinning a dependency

Consumers targeting the `0.2` line should require `>= 0.2.0, < 0.3.0`.

**pkg-config** (for configure scripts, Meson, Autotools, or FFmpeg):

```sh
pkg-config --cflags --libs "libmoq5-service >= 0.2.0" "libmoq5-service < 0.3.0"
```

Use `libmoq5` instead of `libmoq5-service` when linking only the sans-I/O core.
Because `Version:` is always numeric, the same range check works against
pre-release builds (`-dev`, `-rc.N`); query the full string with
`pkg-config --variable=moq_version_string libmoq5-service`.

**CMake:**

```cmake
find_package(libmoq5 0.2.0 CONFIG REQUIRED COMPONENTS service)
target_link_libraries(my_app PRIVATE moq::service)
```

Because `libmoq5ConfigVersion.cmake` enforces `SameMinorVersion` while the
major version is 0, `find_package(libmoq5 0.2.0 ...)` accepts any `0.2.x`
release and rejects `0.3.0` and newer.

**Language bindings:** Cargo's default `^0.2` requirement already pins to the
`0.2` line; Python packages should pin `>=0.2.0,<0.3.0`.

**Relay libraries:** `find_package(libmoq5 0.2.0 ... COMPONENTS relay)` still
uses the package-wide `SameMinorVersion` check, with the exact-release binding
enforced at load time by the per-release SONAME / install name. Embedders that
want configure-time pinning can pass `EXACT` to `find_package` or require
`"libmoq5-relay = 0.2.0"` with `pkg-config`.

## When 1.0 arrives

1.0 is earned, not scheduled; there is no target date. It comes once the core
and service tiers have gone two consecutive minor releases without a breaking
change and each shipped binding has users outside the project.

## Outside the compatibility promise

- **Pre-release builds (`-dev`, `-rc.N`):** development and release-candidate
  builds are not covered by the compatibility promise.
- **Protocol drafts:** MOQ5 implements IETF Internet-Drafts whose support is
  provisional. A minor release may add a draft, or remove one after the
  preceding minor's changelog announces its removal. Removing a draft never
  breaks the application ABI: its version value stays reserved, and requesting
  it fails with an unsupported error. Draft-specific wire codecs form a tooling
  tier that follows its draft rather than the application ABI. Wire
  compatibility between two releases holds for the drafts both support (listed
  in each release's changelog).
- **Relay libraries (`libmoq5-relay-core`, `libmoq5-relay`):** the relay
  libraries sit outside the compatibility line until their shape settles. Their
  public API and layouts may change in any release, patch releases included.
  Their SONAME and install name therefore carry the full release
  (`.so.0.Y.Z` / `.0.Y.Z.dylib`), so a binary linked against one release will
  not load another and fails to start instead; embedders rebuild against the
  installed headers of each release. Their exported symbol lists are still
  compared exactly and every change is listed in the changelog (see
  [Relay Embedding Contract](../relay/docs/api.md)).
- **Uninstalled and test-only seams:** internal test hooks are never exported
  or installed and carry no stability guarantee.
- **Non-default build configurations:** each release's committed symbol lists
  and ABI checks cover its configuration of record
  (`cmake/MoqReleaseConfiguration.cmake`): shared libraries with the simulator,
  every media tier (LOC, CMAF, MPEG-TS, codec signaling, CMAF packager,
  LOCMAF, media object, MSF, playback), the service tier, the PicoQUIC adapter
  and its threaded helper, the PicoQUIC WebTransport adapter and its managed
  facade, and the OpenSSL certificate verifier. The other transport adapters
  (mvfst, proxygen, wtquic, MsQuic, and the browser/WASM WebTransport facade)
  sit outside it. Other option combinations are supported builds whose
  libraries export a subset of those symbol lists, but they are not promised as
  separate ABIs.
