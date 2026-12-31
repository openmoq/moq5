# Media service examples

Build a sender and receiver, then connect them through an existing MoQ relay.
The examples use the media API and keep network and protocol details inside
the library.

## Quick start

You need C and C++ compilers, CMake 3.20+, Make, Git, `pkg-config`, and
OpenSSL development files. On Debian or Ubuntu:

```sh
sudo apt-get install -y gcc g++ cmake make libssl-dev git pkg-config
```

On macOS with Homebrew OpenSSL, set
`export OPENSSL_ROOT_DIR="$(brew --prefix openssl@3)"` first.

From the MOQ5 repository root, fetch and build the pinned `picoquic` and
`picotls` dependencies, then configure and build:

```sh
eval "$(scripts/setup_picoquic_deps.sh)"
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release \
    -DMOQ_BUILD_TESTS=OFF \
    -DMOQ_BUILD_SERVICE=ON -DMOQ_BUILD_MSF=ON -DMOQ_BUILD_PLAYBACK=ON \
    -DMOQ_BUILD_ADAPTER_PICOQUIC=ON -DMOQ_BUILD_PQ_THREADED=ON \
    -DMOQ_PICOQUIC_SOURCE_DIR="$MOQ_PICOQUIC_SOURCE_DIR" \
    -DMOQ_PICOTLS_PREFIX="$MOQ_PICOTLS_PREFIX"
cmake --build build -j
```

- Add `-DBUILD_SHARED_LIBS=ON` to build shared libraries (the default is
  static).
- Add `-DMOQ_BUILD_ADAPTER_PICO_WT=ON -DMOQ_BUILD_PICO_WT_MANAGED=ON` for
  WebTransport (`https://host:port/path`).

Install once the full build above finishes (defaults to `/usr/local`; pass
`--prefix /your/prefix` to install elsewhere without `sudo`):

```sh
sudo cmake --install build
```

On Linux, after installing shared libraries into `/usr/local`, update the
dynamic linker cache:

```sh
sudo ldconfig
```

To try the examples, use a relay that accepts raw QUIC and has a trusted TLS
certificate. Replace `relay.example.com:4433` with its address. Start the
sender in one terminal:

```sh
./build/examples/service/moq_example_media_send \
    moqt://relay.example.com:4433 example video
```

Start the receiver in another terminal:

```sh
./build/examples/service/moq_example_media_receive \
    moqt://relay.example.com:4433 example
```

The receiver prints the discovered track and received objects. The sender
uses placeholder payloads to demonstrate delivery; they are not playable
video. Stop either example with Ctrl+C.

For a local relay with a self-signed certificate, append
`--insecure-skip-verify` to both commands. See
[run examples](#run-against-a-test-relay) for namespaces, FFmpeg publishing,
the player example and draft selection, and
[consuming an installed libmoq5](#consuming-an-installed-libmoq5-meson--pkg-config)
for `pkg-config` and Meson.

## Using the examples

These are the consumer-facing examples: the high-level libmoq surface a media
application (FFmpeg, VLC, OBS, a GStreamer plugin, your own player/encoder)
should use. They use **only public headers** and link **`moq::service`** — no
`moq_session_t`, no subscriber/publisher facade, no adapter or transport types.

- `media_receive.c` — connect an endpoint, attach a receiver, observe catalog
  discovery (`TRACK_ADDED` / `CATALOG_READY`), and poll media objects. Uses
  `auto_subscribe = true` (see *Subscription modes* below).
- `media_send.c` — connect an endpoint, attach a sender, add a track, and write
  media objects (placeholder payloads; see the note below).
- `media_player.c` — play a namespace through `moq_media_player`: track
  selection, ordering and timing done for you, with decoder-ready access units
  out (CONFIGURE / TIMELINE / UNIT / DISCONTINUITY / END). Built when the
  playback engine is (`MOQ_BUILD_PLAYBACK=ON`). See *Receiver objects or
  player access units?* below.

### Receiver objects or player access units?

Both read the same catalog and media; they differ in what they hand you.

- **The receiver** (`media_receive.c`) gives you **objects**: every track the
  catalog describes, any packaging (RAW/LOC, CMAF/CMSF, MPEG-TS), each object
  with its timing metadata, in arrival order per track. You choose and
  subscribe tracks, reorder, wait out gaps, map times to a clock and decide
  when to present. Use it for remuxing, recording, relaying into another
  framework that does its own buffering, or a packaging the player does not
  play.
- **The player** (`media_player.c`) gives you **access units for a decoder**:
  RAW/LOC video (the units as published, e.g. H.264 Annex-B), and AAC-LC
  (`mp4a.40.2`) or Opus audio. It selects tracks (AUTO plays one
  catalog render group; MANUAL takes your selection), puts units in decode
  order, settles gaps, losses and ends, maps each track onto a timeline and
  says how every track ended. You feed its CONFIGURE to your decoder, its
  UNITs to the decoder in order, and present at each unit's time on its
  TIMELINE. The example has no decoder: it prints and checks the outputs,
  and `--dump DIR` writes the encoded units and their boundaries to files,
  which is not rendering.

Both run on one owner thread of yours; see `docs/media-player.md` for the
player's contracts.

These C examples leave the media companion at its default, AUTO, which follows
the draft the endpoint negotiates. On drafts 16/18 that is the legacy profile:
LOC-01 object metadata and Group IDs from 0. On draft 22 it is the draft-22
profile: LOC-05 object metadata and Group IDs starting at the sender's wallclock
milliseconds. Without a supplied Codec String, the metadata bytes are the same
as LOC-04. Every profile, including explicit LEGACY and unresolved AUTO,
publishes MSF-01 catalogs with `"version":"draft-01"` and supplied init data in
the root `initDataList`, referenced by each track's `initRef`.
On draft 22 the sender generates the LOC block from the typed fields of
each RAW `write`: a capture time (`has_capture_time`) is a Unix-microsecond
Timestamp; a presentation time alone, as in `media_send.c`, is media time and
goes out with a Timescale of 1000000, so it is never presented as a wall
clock. Setting `companion_profile` explicitly (with the `*_cfg_init_sized`
initializers) pins one profile: `MOQ_MEDIA_COMPANION_LEGACY_MSF01_LOC01` works
only on drafts 16/18; `MOQ_MEDIA_COMPANION_D22_MSF01_LOC04_PUBLIC` and
`MOQ_MEDIA_COMPANION_D22_MSF01_LOC05_PUBLIC` work only on draft 22, where RAW
writes must then carry their own LOC metadata.

## The model

```
moq_endpoint_t            URL -> managed connection + MoQ session.
  ├─ moq_media_receiver_t  catalog-driven receive: track discovery + objects.
  └─ moq_media_sender_t    advertise a namespace, publish a catalog, send media.
```

You give the endpoint a URL and the receiver/sender a namespace. The endpoint
owns everything below the API: the network thread, ALPN/WT-protocol version
negotiation, TLS and certificate verification, and the catalog
subscription/publication. Your code never touches the session.

### Subscription modes

The receiver has two ways to decide which catalog tracks to receive:

- **`auto_subscribe = true`** — every catalog track is subscribed automatically
  after discovery. This is the simple-player default and what `media_receive.c`
  uses.
- **`auto_subscribe = false`** — discovery only. The receiver surfaces
  `TRACK_ADDED` / `CATALOG_READY` but subscribes nothing until you call
  `moq_media_receiver_subscribe_track(rx, track, cfg)`. This is the integration
  model for **FFmpeg / VLC / GStreamer**: poll `TRACK_ADDED`, build the streams
  or pads, then subscribe only the tracks the application actually needs.

Both `subscribe_track` and `unsubscribe_track` are asynchronous: `MOQ_OK` means
the desired state was recorded, not that the peer accepted (acceptance shows up
as objects via `poll_object`; a peer rejection surfaces `MOQ_MEDIA_TRACK_ENDED`
for that track without failing the receiver). `unsubscribe_track` pauses delivery
and purges that track's already-queued objects, so enabling/disabling a track is
a cheap toggle you can flip as often as the UI demands. The `cfg` chooses the
start point — `MOQ_MEDIA_START_CURRENT` (live edge, the default) or
`MOQ_MEDIA_START_NEXT_GROUP` (a clean group boundary) — and an optional
subscriber priority; pass `NULL` for the defaults.

Note that enable/disable is a delivery **pause/resume** on the existing
subscription, not a seek or reconfiguration: the start mode and priority apply
only when the subscription is first issued. Re-enabling a track resumes it where
it is; it does not reapply `cfg` or rejoin at a new requested point. Changing the
start point or priority would require the subscription to end first.

### Lifecycle

1. `moq_endpoint_cfg_init` + `moq_endpoint_connect` — returns immediately;
   the connection and handshake complete asynchronously.
2. `moq_media_receiver_attach` / `moq_media_sender_attach` with
   `cfg->endpoint = NULL` (attach mode: you own the endpoint). The sugar
   `*_create` path instead builds and owns a private endpoint from
   `cfg->endpoint`.
3. Drive from your own thread: receiver `poll_track` / `poll_object` / `wait`;
   sender `add_track` (before readiness) then `write`.
4. Teardown, in order: for a finite publication, end its tracks
   (`moq_media_sender_end_track`) and call `moq_endpoint_drain(ep, timeout_us)`
   while the sender is **still attached** -- destroying it first discards what
   it still has queued, end-of-track markers included -- then destroy the
   child (`*_destroy`), then `moq_endpoint_stop`, then `moq_endpoint_destroy`.
   (`stop` refuses with `MOQ_ERR_WRONG_STATE` while a child is still attached
   and remains an abrupt stop when you skip the drain.) `moq_endpoint_drain`
   succeeds once the attached services have handed over the output they owe
   (media retained for a track nobody has subscribed to, and an end-of-track
   marker queued behind it, are not owed; an accepted publication paused at
   Forward 0 still owes its end, so its drain times out) and the
   transport has flushed it: on the picoquic backends that also means the peer
   has acknowledged every stream's sent bytes, FIN and RESET (MsQuic may wait
   for acknowledgement too).
   It is transport acknowledgement, not the peer application having consumed
   the media.
   A drain that returns `MOQ_DONE` (timeout) or `MOQ_ERR_INTERRUPTED` discards
   and latches nothing: owed output stays owed, and `moq_endpoint_drain` may be
   called again any number of times (after an interrupt, once the latch is
   cleared). An application that polls its own cancellation on the draining
   thread can drain in short slices (tens of milliseconds or more, such as
   100 ms) up to its overall timeout and check between slices; from another
   thread, `moq_endpoint_set_interrupted(ep, true)` wakes a blocked drain,
   which returns `MOQ_ERR_INTERRUPTED`.

For WebTransport interop with deployed relays that negotiate WT but omit the
`reset_stream_at` transport parameter required by draft-ietf-webtrans-http3, the
pico-WT managed client now has a self-gated compatibility path. There is no
example flag or endpoint-cfg knob to set; compliant peers are unaffected, and
the tolerance applies only on the WT client path.

### Threading

The endpoint runs one network thread; all session work happens there. Your
application thread only calls the public poll/wait/write surface, which is
internally synchronized. `moq_endpoint_set_interrupted(ep, true)` is a sticky
latch: every blocking call on the endpoint and its attachments returns
`MOQ_ERR_INTERRUPTED` immediately — this is the natural hook for GStreamer
`unlock()`, a VLC abort, or FFmpeg's interrupt callback.

### Ownership

- Receiver: `poll_object` MOQ_OK **transfers** the object's buffers to you;
  release them with `moq_media_object_cleanup(&obj)` on the polling thread.
- Sender: `write` MOQ_OK **transfers** your payload `moq_rcbuf_t` to the
  service. On any non-OK return you still own it and must `moq_rcbuf_decref`.

### Ending a track (EOS)

For a finite stream (a file, a clip, a stopped capture) call
`moq_media_sender_end_track(s, track)` to signal a clean end-of-stream. After the
track's already-queued objects drain, the service ends each subscription
with a reliable `END_OF_TRACK` over a subgroup **stream** (not a QUIC datagram,
so it does not depend on datagram negotiation). A track this sender published
itself (`publish_tracks`) sends the END_OF_TRACK status object on its publication
before completing it with TRACK_ENDED, so a relay can forward and retain the end.
A destination at Forward 0, a window excluding the terminal location, or the
group-ID ceiling uses the terminal control message alone. Receivers surface
`MOQ_MEDIA_TRACK_ENDED` and
`moq_media_receiver_track_state` returns `ENDED` — the EOS signal a
GStreamer/FFmpeg/VLC/OBS integration forwards downstream, rather than treating
connection teardown as the end. Ending one track does **not** end other tracks or
close the session, so a multi-track sender can end video while audio continues.
After `end_track`, `write` for that track returns `MOQ_ERR_WRONG_STATE`; a repeat
`end_track` is an idempotent `MOQ_OK`.

### Decoder configuration / init_data

Codec init/decoder config travels in the **catalog**, not in the media objects:

- The sender sets `moq_media_track_cfg_t.init_data` to the encoder's extradata —
  H.264/HEVC SPS/PPS/VPS, an AAC `AudioSpecificConfig`, or a CMAF init segment.
  This applies to **any** packaging (RAW/LOC or CMAF) when the codec needs it.
  The service copies it during `add_track` (your buffer need not outlive the
  call). Every companion on drafts 16/18/22 publishes supplied RAW audio/video,
  CMAF and MPEG-TS initialization as a base64 `"inline"` entry in the root
  **`initDataList`**, referenced from the track via **`initRef`**. Tracks with
  identical init bytes share a single stable ID. Removing the first track does
  not change that ID for surviving tracks; reusing a removed name for different
  bytes gets a distinct ID. An init-bearing late addition publishes a full
  independent catalog; an init-less addition can still use a delta.

  RAW may leave init empty when its codec carries parameter sets in-band.
  CMAF requires a nonempty header at `add_track`, even before AUTO resolves and
  even with `validate_cmaf = false`. Missing init returns `MOQ_ERR_INVAL` with a
  NULL output handle and leaves the sender unchanged, so a corrected call can
  retry immediately. The service does not repeat track init in media objects.
- The receiver gets two forms at `TRACK_ADDED`. Like every span and array in
  the description, both are **owned by the track handle** and remain valid until
  the receiver is destroyed, across catalog updates:
  - `desc.codec_config` — the **decoder extradata** (SPS/PPS/VPS, AAC ASC), for
    every packaging except MPEG-TS, where it is empty. It is also empty when
    the track carries no decoder configuration. This is what you feed a decoder.
    For a CMAF track whose init segment parsed, `desc.cmaf` also points at the
    parsed header record
    (codec kind, dimensions, sample entry such as `avc1` vs `avc3`, CENC
    parameters); it is NULL for LOC and MPEG-TS tracks.
  - `desc.init_data` — the **full container/init segment** (for CMAF the
    `ftyp`+`moov`). Muxers/recorders that reproduce the container want this;
    decoders usually do **not**. This is the **resolved** segment whether the
    catalog carried it by reference or in a supported older inline format;
    the application sees the bytes either way and never resolves the reference
    itself.
- `init_data` is **not** app-written per-object metadata. Per-object LOC headers
  are generated by the service from the typed fields on each `write`.
- In v0 a mid-stream codec/config change is modeled as a **new track / config
  generation** (a new catalog entry), not by mutating a live track's
  `init_data`.

Service catalog emission uses this shape even for explicit LEGACY. Earlier
D16/D18 service output used `"version":"1"` and per-track RAW `initData`; peers
that depended on that output must accept the canonical form. The receiver still
accepts supported legacy catalog forms. The low-level C catalog codec retains
its explicit version-form selector and default.

### CMAF bytes and decoder config

Where a polled object's media bytes live depends on `obj.packaging`:

- **CMAF** keeps the container context: the full fragment is `obj.fragment`. The
  decoder/muxer sample bytes are the mdat slice — `obj.fragment.data +
  obj.mdat_offset` for `obj.mdat_len` bytes. `obj.payload` is **empty** for
  CMAF; reading it (and seeing 0 bytes) is the common footgun. Decode the mdat
  slice; keep the whole `fragment` if you need the framing.
- **RAW / LOC / simple** objects put the media in `obj.payload` (`obj.fragment`
  is empty).
- For decoder setup, prefer `desc.codec_config` (extradata). Reach for
  `desc.init_data` only when you need the full init segment (e.g. a muxer or
  recorder reproducing `ftyp`+`moov`).

`media_receive.c` branches on `obj.packaging` and prints the right lengths for
each so the distinction is visible end to end.

### CMSF catalog metadata (SAP, content protection)

A CMSF (CMAF-constrained MSF) catalog carries optional per-track metadata that
`media_receive.c` prints at `TRACK_ADDED`. It is absent on a plain MSF catalog;
guard on the `has_*`/count fields before reading.

- **SAP starting types** (CMSF §3.5.2) — `desc.has_max_grp_sap` /
  `desc.max_grp_sap` and `desc.has_max_obj_sap` / `desc.max_obj_sap` describe the
  random-access structure: the highest SAP type number that starts a group or
  an object, respectively. libmoq surfaces them as advisory hints; it does not
  enforce them.
- **Content protection** (CMSF §4) — `desc.content_protection_ref_ids[]` lists
  the `contentProtectionRefIDs` for an encrypted track. Resolve each id to its
  root DRM entry (scheme `cenc`/`cbcs`, `defaultKID`s, `drmSystem`) with
  `moq_media_receiver_find_content_protection(rx, ref_id)`. **libmoq carries
  this DRM metadata only — decryption is the application/CDM's job.** All spans
  borrow from the receiver-retained catalog and stay valid for the receiver's
  lifetime; copy them if you outlive it.

### Validating CMAF output (sender)

A CMAF **sender** gets strict output checking by default:
`moq_media_sender_cfg_t.validate_cmaf = true` after the cfg initializers. The
service validates each written CMAF object against CMSF §§3.3 and 3.4, matching
its `track_ID` to the parsed CMAF init segment when available. At a group start,
a declared SAP type must be TYPE_1 or TYPE_2. Without a declaration, the first
sample must be a sync sample; its exact SAP type may be unknown, but a non-sync
sample is rejected. These checks apply to CMAF and LOCMAF tracks; RAW/LOC writes
are unaffected.
Set `validate_cmaf = false` after init only for deliberate passthrough in hot
paths where you trust the muxer.

### Catalog retrieval

The receiver subscribes to the catalog track for discovery and later updates.
The application observes `TRACK_ADDED` / `CATALOG_READY`; bootstrap depends on
the negotiated draft:

- **Drafts 16/18:** SUBSCRIBE plus a **Joining FETCH(offset = 0)** retrieves the
  retained catalog. If the FETCH fails, a later live independent catalog can
  still establish discovery. A plain SUBSCRIBE does not replay the retained
  base generation.
- **Draft 22:** SUBSCRIBE includes an **initial fill**. Discovery waits for its
  independent base and all deltas through the initial acknowledgement's Largest.
  A failed or incomplete fill latches `CATALOG_UNUSABLE` on the receiver; a later
  live generation cannot replace the failed history. If the acknowledgement has
  no Largest and the fill ends with NO_STREAM, the receiver instead waits for
  the first live independent catalog.

## Building

### Compile only (no transport)

The examples link only `moq::service`. `MOQ_BUILD_SERVICE` requires
`MOQ_BUILD_MSF` (the media-object normalizer is on by default), so to compile
without any transport dependency:

```sh
cmake -S . -B build -DMOQ_BUILD_TESTS=OFF -DMOQ_BUILD_SERVICE=ON -DMOQ_BUILD_MSF=ON
cmake --build build --target moq_example_media_receive moq_example_media_send
```

Add `-DMOQ_BUILD_PLAYBACK=ON` and the `moq_example_media_player` target for
the player example.

This builds the binaries, but with no transport facade compiled in `connect()`
returns `MOQ_ERR_UNSUPPORTED` at runtime. For a working build and install,
follow [Quick start](#quick-start).

### Run (against a test relay)

TLS certificate verification is on by default — point these at a relay with a
trusted certificate. For a **local self-signed** test relay, append
`--insecure-skip-verify` (testing only):

```sh
./build/examples/service/moq_example_media_send    moqt://127.0.0.1:4433 example video --insecure-skip-verify
./build/examples/service/moq_example_media_receive moqt://127.0.0.1:4433 example       --insecure-skip-verify
```

Without `--draft`, `moq_example_media_receive` and `moq_example_media_player`
negotiate the highest common draft; `--draft` offers exactly `16`, `18` or
`22`.

**Namespaces:** these examples split `<namespace>` into tuple fields at `/`
(`demo/live` is the two-field namespace `demo`, `live`). Tools that take the
MOQT serialized name format (draft-ietf-moq-transport-22 §8.8) — such as
FFmpeg's `-moq_namespace` — join namespace fields with `-` (and separate a
track name with `--`). So FFmpeg's `-moq_namespace demo-live` is `demo/live`
here; passing `demo-live` subscribes to the single-field namespace `demo-live`
and finds nothing.

`moq_example_media_publish_loc` (real H.264 from stdin) takes the same flag and
the same secure default; `[track]` and `--insecure-skip-verify` may appear in
either order:

```sh
ffmpeg ... -f h264 pipe:1 \
  | ./build/examples/service/moq_example_media_publish_loc \
      moqt://127.0.0.1:4433 example video --insecure-skip-verify
```

Play what is published with the player example: AUTO selection, or name the
tracks to play (each track without a catalog render group gets a timeline of
its own):

```sh
./build/examples/service/moq_example_media_player moqt://127.0.0.1:4433 example \
    --insecure-skip-verify
./build/examples/service/moq_example_media_player moqt://127.0.0.1:4433 example \
    --track video --track audio --seconds 60 --insecure-skip-verify
```

For a finite publication, `--finite --dump DIR` turns it into a check: it
succeeds only if every track ends by the publisher's END_OF_TRACK with every
location settled, and writes each track's units with their boundaries and
decoder configurations. `DIR` is created if need be; files already in it are
never overwritten. `scripts/check_media_player_dump.py` then decodes the
dump and compares it with the published file, and
`scripts/live_media_player_cases.sh` runs a table of such cases (drafts,
transports, media, joins, interruption, publisher loss, decoder pressure)
against a relay.

### Consuming an installed libmoq5 (Meson / pkg-config)

The service tier ships a pkg-config file unless the build enables mvfst,
proxygen or the direct MsQuic managed backend. Those configurations require
CMake consumers. For other configurations, after `cmake --install`, a non-CMake
build can use:

```
pkg-config --cflags --libs libmoq5-service
```

In Meson:

```meson
moq_service = dependency('libmoq5-service')
executable('player', 'player.c', dependencies: moq_service)
```

`libmoq5-service.pc` requires `libmoq5` and, when built,
`libmoq5-pico-wt-managed`, `libmoq5-wtquic-network-managed` and
`libmoq5-wtquic-msquic-managed`. The core/codec and transport link chain comes
through in one `pkg-config` call. It is a separate package from `libmoq5.pc` —
the service tier is optional and not folded into the core `.pc`.

## Note on `media_send.c`

Its payloads are placeholder bytes, not an encoded bitstream — the example
shows the send *lifecycle*, not media encoding. A real sender passes encoded
access units (e.g. H.264 byte-stream AUs) as the payload and sets `is_sync`
on random-access points; the service generates the LOC timing/keyframe
metadata from the typed fields (LOC-01 on drafts 16/18, LOC-05 on draft 22,
where this example's presentation times are sent as media time). For a worked
codec integration over a real relay, see the GStreamer `moqsrc`/`moqsink`
elements.
