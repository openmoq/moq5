# Transport integration guide

**Network policy:** `wtquic-network` / `.wtquicNetwork` currently returns
synchronous `MOQ_ERR_UNSUPPORTED` / `.unsupported` before Network startup,
even when packaged. No implicit fallback occurs. The current adapter requires
admission-qualified FLOW_CONTROLLED support; native WT Network remains a
separate delivery-only provider. Network lifecycle/queue examples below describe
retained mechanisms, not an available LibMoQ connection path. Use a supported
backend for media. Old Network MoQ success receipts are not current qualification;
the registered managed/endpoint Network tests now assert the rejection contract.

This guide is for an external integrator wiring libmoq into an
application (VLC, FFmpeg, OBS, a custom player/publisher) **using only
public headers, examples, and tests** — no private context.

libmoq's protocol core is sans-I/O. A *transport adapter* connects a
`moq_session_t` to a real QUIC/WebTransport stack. A *managed facade*
goes one step further: it owns the QUIC context, a managed execution
context (a network thread, or wtquic-Network's serial queue), the
connection lifecycle, and the session, and hands you a running
`moq_session_t` to drive. Applications almost always want a managed
facade.

The managed facades (picoquic raw, picoquic WebTransport, mvfst raw,
proxygen WebTransport) share one consumer pattern and one hard threading
rule (the session is single-thread-confined). Learn them once; the
per-backend differences are small. proxygen WebTransport also offers a
C++ attach mode for callers that already own a `proxygen::WebTransport`
(see §10).

---

## 1. Choosing a backend

| | Transport | Stack | Deps | Installed / stable today | Managed C facade | Best fit |
|---|---|---|---|---|---|---|
| **picoquic raw** | raw QUIC (ALPN `moqt-16` / `moqt-18` / `moqt-22`) | picoquic (C) | light (C, picotls, OpenSSL or mbedTLS) | yes — `moq/picoquic.h` installed; threaded helper installed when `MOQ_BUILD_PQ_THREADED=ON` | `moq_pq_threaded_t` | default for native apps; smallest dependency footprint |
| **picoquic WebTransport** | WebTransport over HTTP/3 (ALPN `h3`) | picoquic h3zero/picowt (C) | light (same as picoquic + HTTP/3) | yes (experimental) — `moq/pico_wt.h` installs (CMake + `libmoq5-pico-wt.pc`); `moq/pico_wt_managed.h` installs (CMake + `libmoq5-pico-wt-managed.pc`) when `MOQ_BUILD_PICO_WT_MANAGED=ON` | `moq_pico_wt_managed_t` (experimental) | browser/WebTransport interop |
| **mvfst raw** | raw QUIC (one ALPN of `moqt-16` / `moqt-18` / `moqt-22`) | Meta mvfst (C++/folly) | heavy (folly, fizz, mvfst, C++ toolchain) | yes — installed, but **CMake-only** (no `pkg-config` entry) | `moq_mvfst_managed_t` | servers/relays already in the folly ecosystem; multi-connection server |
| **proxygen WebTransport** | WebTransport | proxygen (C++) | heavy (proxygen/folly) | yes (experimental) — installed as **CMake-only** components `adapter-proxygen-wt` (attach) + `adapter-proxygen-wt-managed` (managed), no `.pc` | `moq_proxygen_wt_managed_t` (experimental) | WebTransport in a proxygen/folly C++ service — see §10 |
| **wtquic Network.framework** | WebTransport over HTTP/3 (Network.framework) | wtquic `network` component (C, Apple-only) | light (wtquic; no MsQuic for this path) | packaged, but creation is refused — `moq/wtquic_network_managed.h` installs (CMake component `adapter-wtquic-network-managed` + `libmoq5-wtquic-network-managed.pc`) when `MOQ_BUILD_WTQUIC_NETWORK_MANAGED=ON` | `moq_wtquic_network_managed_t` returns `MOQ_ERR_UNSUPPORTED` for valid configurations on every draft | Unavailable under the current receive-admission policy |
| **wtquic MsQuic** | WebTransport over HTTP/3 (MsQuic) | wtquic `msquic` component (C) | MsQuic + wtquic (C) | yes (experimental) — `moq/wtquic_msquic_managed.h` installs (CMake component `adapter-wtquic-msquic-managed` + `libmoq5-wtquic-msquic-managed.pc`) when `MOQ_BUILD_WTQUIC_MSQUIC_MANAGED=ON` | `moq_wtquic_msquic_managed_t` (experimental; lane API, coordinator + doorbell worker threads; service-tier client-only) | cross-platform WebTransport over MsQuic; real multi-version negotiation |

Quick rules of thumb:

- **Native client/player, want the lightest build →** picoquic raw
  (`moq_pq_threaded_t`). This is what the VLC input module uses today.
- **Need WebTransport interop →** picoquic WT (`moq_pico_wt_managed_t`),
  accepting that it is experimental (installed under
  `MOQ_BUILD_PICO_WT_MANAGED=ON`; CMake component or `libmoq5-pico-wt-managed.pc`).
- **Already a folly/mvfst service, or need a multi-connection server →**
  mvfst (`moq_mvfst_managed_t`).
- **proxygen WT →** managed facade `moq_proxygen_wt_managed_t` (drives the
  WT CONNECT, owns the thread + session; explicit-select only — see §10), or
  a C++ attach mode where you own the `proxygen::WebTransport*` and the
  session lifecycle yourself. Installable CMake-only (no `.pc`).
- **WebTransport on Apple's system stack is currently unavailable through
  LibMoQ.** `moq_wtquic_network_managed_t` refuses creation before allocation
  or network startup, including when draft-22 is selected. The retained
  lifecycle examples below do not provide a working connection or fallback.
- **Cross-platform WebTransport over MsQuic →** wtquic MsQuic managed facade
  (`moq_wtquic_msquic_managed_t`): WebTransport with real per-connection
  multi-version WT-Protocol negotiation, owns its coordinator + doorbell worker
  threads. From the service tier it is the client-only
  `MOQ_TRANSPORT_BACKEND_WTQUIC_MSQUIC`. Distinct from **direct MsQuic**
  (raw QUIC, exact-version, `MOQ_TRANSPORT_BACKEND_MSQUIC`) and **wtquic
  Network.framework** (Apple-only system stack).

---

## 2. The common managed-consumer pattern

Available managed facades follow the same shape. Names differ by a prefix
(`moq_pq_threaded_`, `moq_pico_wt_managed_`, `moq_mvfst_managed_`,
`moq_msquic_managed_`); the flow is identical.

The three **raw-QUIC** managed adapters — msquic, mvfst, and
picoquic_threaded — and the **wtquic Network.framework managed client**
(`moq_wtquic_network_managed_`, WebTransport, Apple/client-only) share the
unified **lane** API: the pump callback is
`on_lane_pump(handle, lane, now, user)`, servers iterate a lane's
connections with `<prefix>_lane_next_conn(lane, prev)`. Each lane is a serialized
domain. Msquic supports multiple lanes; raw picoquic servers support lane groups
on supported POSIX `SO_REUSEPORT` platforms. Windows raw picoquic servers,
raw picoquic clients, mvfst, and the wtquic Network client retain one lane
(`lane_count > 1` is unsupported; server counts above the picoquic maximum
are invalid). The wtquic Network client owns one client connection. The other
WebTransport managed adapters (`moq_pico_wt_managed_`, proxygen) still
use the older `on_pump(handle, now, ctx)` shape.

```c
/* 1. Configure (ABI-safe: always cfg_init first). */
moq_<backend>_cfg_t cfg;
moq_<backend>_cfg_init(&cfg);
cfg.alloc        = moq_alloc_default();      /* or your allocator */
cfg.perspective  = MOQ_PERSPECTIVE_CLIENT;   /* or _SERVER */
cfg.host         = "203.0.113.4";            /* client: remote host */
cfg.port         = 4433;
cfg.on_lane_pump = on_lane_pump;             /* lane adapters: REQUIRED,
                                              * see §3 (pico-WT/proxygen
                                              * still use on_pump) */
cfg.on_lane_pump_ctx = &app;                 /* (mvfst: user_ctx;
                                              * wtquic-Network:
                                              * on_lane_pump_user) */
/* cert policy: see §5 */

/* 2. Create — starts the managed execution context (a network
 *    thread; wtquic-Network instead binds its backend serial
 *    queue), returns once it is underway (or failed). The TLS/WT
 *    handshake completes asynchronously. */
moq_<backend>_t *t = NULL;
if (moq_<backend>_create(&cfg, &t) != MOQ_OK) { /* handle */ }

/* 3. App thread: block until the managed execution context
 *    signals progress. Never touch the session from here. */
while (!app.done) {
    moq_result_t r = moq_<backend>_wait(t, 100000 /* us */);
    if (r == MOQ_ERR_CLOSED) break;          /* stopped / fatal / exit */
    /* drain your own cross-thread queue here */
}
if (moq_<backend>_is_fatal(t)) { /* report fatal_code */ }

/* 4. Stop then destroy, from the app thread, never from a callback. */
moq_<backend>_stop(t);       /* idempotent; waits for managed
                              * teardown (joins the thread, or the
                              * wtquic-Network queue drain) */
moq_<backend>_destroy(t);
```

`wait()` returns `MOQ_OK` (the pump ran), `MOQ_DONE` (timeout, no
activity), or `MOQ_ERR_CLOSED` (stopped, fatal, or the pump asked to
exit). `timeout_us == 0` is a non-blocking poll; `UINT64_MAX` waits
indefinitely. `wake()` (any thread, coalesced) nudges the managed
context to run the pump callback (`on_lane_pump` or `on_pump`) when
your app thread has queued work for it — absent a concurrent stop,
every accepted wake is followed by at least one pump pass (bursts may
share a pass; a wake racing stop may be absorbed by teardown).

> mvfst note: `destroy()` calls `stop()` internally, so the mvfst
> example calls only `destroy()`. The other facades expect explicit
> `stop()` then `destroy()`. Calling `stop()` before `destroy()` is
> always safe.
>
> wtquic-Network variation (`moq_wtquic_network_managed_`): the pump user
> field is `on_lane_pump_user`; there is NO network thread — wtquic's
> backend-owned serial queue is the session domain, so blocking
> `stop()`/`join()`/`wait()` are off-domain-only and actor hosts use
> `stop_begin()` + `cfg.on_stopped` instead; the lane iterator and
> conn-view accessors are STRICT (valid only inside `on_lane_pump` —
> posted closures use the `managed_session()`/`managed_adapter()`
> actor escape hatch); and wake() rings a preallocated doorbell —
> non-allocating and coalesced like the other facades, with one honest
> caveat: an MOQ_OK wake racing stop may be absorbed by teardown
> (MOQ_OK is not a delivery receipt across a stop race).

---

## 3. Threading rules (read this twice)

`moq_session_t` is **single-thread-confined**. The managed facade runs
it on its own managed execution context (a network thread, or
wtquic-Network's serial queue). Therefore:

- **The pump callback (`on_lane_pump` or `on_pump`) is the only place
  you may call `moq_session_*`, `moq_sub_*`, or `moq_pub_*`.** It runs
  on the managed thread (or, for wtquic-Network, the serial-queue
  domain) between transport service calls. Subscribe, poll events, read objects,
  publish — all here. Return `0` to continue, nonzero to request a clean
  loop exit (after which `wait()` returns `MOQ_ERR_CLOSED` and
  `is_fatal()` stays false).
- The session accessor (`..._session()`) returns NULL until the session
  is up (after the connection / WT CONNECT is established); treat NULL
  as "not ready yet; return 0". Even when the accessor is reachable from
  another thread, **the returned `moq_session_t` is single-thread-
  confined and must only be touched on the managed execution context —
  normally inside the pump callback.** Do not call session APIs on the app
  thread just because the pointer is non-NULL.
- **`on_activity` is signal-only.** Do not call any session/adapter API
  from it — use it to set a flag or signal a condvar.
- **Cross-thread work goes through your own queue.** The pump produces
  (e.g. pushes decoded objects onto a mutex-protected queue); the app
  thread consumes. `wake()`/`wait()` are the only sanctioned
  cross-thread signals into/out of the facade.
- **Never call `stop()`/`destroy()` from the pump callback or
  `on_activity`.**
  A blocking `stop()` from the managed execution context is rejected
  (`MOQ_ERR_WRONG_STATE` for raw picoquic threaded, picoquic WT, and
  an on-domain wtquic-Network call; `MOQ_ERR_INVAL` for mvfst).

This is exactly how the VLC input module is built: the pump fills a
packet queue under a mutex; the demux thread drains it after `wait()`.

---

## 4. Subscriber skeletons

The pump-callback body (`on_lane_pump` or `on_pump`) is nearly
identical across backends — only the
facade type and session accessor differ. A robust pump: get the session
(bail if NULL), subscribe once after setup completes, drain events.

### picoquic raw (`moq_pq_threaded_t`)

```c
#include <moq/picoquic_threaded.h>

static int on_lane_pump(moq_pq_threaded_t *t, moq_pq_threaded_lane_t *lane,
                        uint64_t now, void *ctx) {
    app_t *a = ctx;
    (void)lane;   /* a client's single session: use _session() */
    moq_session_t *s = moq_pq_threaded_session(t);
    if (!s) return 0;
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SETUP_COMPLETE && !a->subscribed) {
            moq_subscribe_cfg_t sc; moq_subscribe_cfg_init(&sc);
            /* fill sc.track_namespace / sc.track_name / sc.filter */
            moq_subscription_t sub;
            if (moq_session_subscribe(s, &sc, now, &sub) >= 0)
                a->subscribed = 1;
        } else if (ev.kind == MOQ_EVENT_OBJECT_RECEIVED) {
            /* atomic-store a flag / push payload to your queue */
        }
        moq_event_cleanup(&ev);
    }
    return 0;
}
/* cfg: perspective=CLIENT, host, port, on_lane_pump, on_lane_pump_ctx.
 * lane_count > 1 -> MOQ_ERR_UNSUPPORTED (single network thread = one lane).
 * Raw QUIC uses MOQ_PQ_ALPN_DEFAULT ("moqt-16"). */
```

### picoquic WebTransport (`moq_pico_wt_managed_t`, experimental)

Identical pump; the cfg adds WT specifics (`path`, `sni`) and the type
changes. This header installs (experimental; CMake component or
`libmoq5-pico-wt-managed.pc`) only when libmoq is built with
`MOQ_BUILD_PICO_WT_MANAGED=ON` (§9).

```c
#include <moq/pico_wt_managed.h>

static int on_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx) {
    app_t *a = ctx;
    moq_session_t *s = moq_pico_wt_managed_session(m);
    if (!s) return 0;
    /* ...same SETUP_COMPLETE → subscribe, OBJECT_RECEIVED → consume... */
    return 0;
}
/* cfg: perspective=CLIENT, host, port, path="/moq", sni,
 * on_pump, on_pump_ctx. WT uses ALPN "h3". */
```

### mvfst raw (`moq_mvfst_managed_t`)

Same pump shape; note mvfst's callback is `on_lane_pump` (it takes a
`lane`), uses a single `user_ctx` (no separate `on_pump_ctx`), and
`moq_session_poll_events_ex` in the example. mvfst is single-EventBase,
so it has exactly one lane; `cfg.lane_count > 1` → `MOQ_ERR_UNSUPPORTED`.

```c
#include <moq/mvfst.h>

static int on_lane_pump(moq_mvfst_managed_t *m,
                        moq_mvfst_managed_lane_t *lane,
                        uint64_t now, void *ctx) {
    app_t *a = ctx;
    (void)lane;   /* a client's single session: use managed_session() */
    moq_session_t *s = moq_mvfst_managed_session(m);
    if (!s) return 0;
    /* ...same SETUP_COMPLETE → subscribe, OBJECT_RECEIVED → consume... */
    return 0;
}
/* cfg: perspective=CLIENT, host, port, on_lane_pump, user_ctx,
 * send_request_capacity=true, initial_request_capacity=16.
 * Raw QUIC. ALPN/version via cfg.alpn_list/alpn_count (default "moqt-16").
 * Exact-version adapter: a single ALPN only; alpn_count > 1 (AUTO) →
 * MOQ_ERR_UNSUPPORTED. cfg.sni overrides the cert-verified name. */
```

Working, runnable references:
`examples/picoquic/`, `examples/pico_wt/client.c`,
`examples/mvfst/managed_subscriber.c`.

> Request credit: to send a SUBSCRIBE the **peer** must grant request
> capacity. A server that wants to accept subscribes sets
> `send_request_capacity = true` and `initial_request_capacity = N`.
> If `moq_session_subscribe` returns an error before the peer has
> granted credit, this is usually why.

---

## 5. Certificate policy

Cert handling is explicit on every client facade:

- **`insecure_skip_verify = true` is test/demo only.** It installs a
  null verifier that accepts any server certificate. Never ship it.
- **Production must verify — and the safe default differs by backend.**
  - **mvfst** does the right thing on default: a client with neither
    `insecure_skip_verify` nor `cert_path` set uses the **system trust
    store** + host/IP identity. Set `cert_path` (PEM CA trust; mutually
    exclusive with `insecure_skip_verify`) to pin a CA.
  - **picoquic** client facades also fail closed on default. Raw
    `moq_pq_threaded` and `moq_pico_wt_managed` clients install a real
    backend verifier (chain + server name) themselves when
    `insecure_skip_verify = false`, and **fail `_create` if it cannot be
    installed** — a default client never connects unauthenticated. OpenSSL
    builds use the system trust store when no CA file is supplied. mbedTLS-only
    raw picoquic builds have no implicit system store here and require an
    explicit PEM CA file through `moq_pq_threaded_cfg_t.ca_file` or the service
    endpoint `ca_file`.
    picoquic's own built-in default has no CA store and would accept any
    cert, which is exactly why these facades install the verifier rather
    than relying on it. To pin a private CA, install your own verifier
    from the `configure_quic(quic, ctx)` hook — it runs after the default
    and transactionally replaces it. The verifier types are not reachable
    from installed headers, so libmoq ships the helper below.
    For application-owned trust, `<moq/picoquic_verify.h>` exposes the boolean
    `moq_picoquic_supports_cert_verify_callback()` query and the
    `moq_result_t` setter `moq_picoquic_set_cert_verify_callback()`.
    The setter returns `MOQ_OK`, or `MOQ_ERR_INVAL`, `MOQ_ERR_UNSUPPORTED`,
    `MOQ_ERR_NOMEM`, `MOQ_ERR_WRONG_STATE` (frozen TLS configuration), or
    `MOQ_ERR_INTERNAL`, as documented in the header. Invalid arguments take
    precedence over provider support. In a `configure_quic` hook, normalize
    the setter result to `result == MOQ_OK ? 0 : -1`. Media consumers use
    the service endpoint's `verify_certificate` configuration instead.
- **Servers** require `cert_path` + `key_path` (`_create` fails
  `MOQ_ERR_INVAL` without them). `insecure_skip_verify` and the CA-pinning
  helper are **client-side** controls for verifying a *server* certificate;
  they do not configure client-certificate authentication. Leave
  `insecure_skip_verify` false in a server configuration: it is not rejected
  for raw servers, but on a server it only selects picoquic's null verifier
  and configures no useful policy. Applications that need mutual TLS
  (client-certificate auth) must configure it explicitly through the transport
  — that is outside this facade's contract.

### Certificate verification: default vs. private CA

**Default verification — usually nothing to do.** With
`insecure_skip_verify = false` (the default) and **no** `configure_quic`
hook, both `moq_pq_threaded` and `moq_pico_wt_managed` install a backend
verifier (certificate chain + hostname/SNI) themselves. OpenSSL builds use the
system trust store. mbedTLS-only raw picoquic builds have no implicit system
trust store here, so they require an explicit PEM CA file through
`moq_pq_threaded_cfg_t.ca_file` or the service endpoint `ca_file`. In all cases,
creation fails closed if no real verifier can be installed.

```c
cfg.insecure_skip_verify = false;   /* default: install a real verifier */
/* no configure_quic needed */
```

**Private CA — pass `ca_file` on raw picoquic, or add a replacement hook.**
`<moq/picoquic_verify.h>` provides
`moq_picoquic_set_cert_verifier(quic, ca_file)`. For raw
`moq_pq_threaded`, prefer `cfg.ca_file` so the automatic fail-closed verifier
can install before any hook; the service endpoint forwards its `ca_file` to the
raw facade. Use `configure_quic` only to replace an already-installed default
with a different TLS policy; pass a **non-NULL** PEM bundle path. picoquic owns
the verifier's lifetime, and the hook runs after the default and
transactionally replaces it. The same helper works for **both** picoquic
transports (both pass a `picoquic_quic_t*`):

```c
#include <moq/picoquic_verify.h>

static int pin_private_ca(picoquic_quic_t *quic, void *ctx) {
    (void)ctx;
    return moq_picoquic_set_cert_verifier(quic, "/etc/moq/ca.pem"); /* 0 = OK */
}

cfg.insecure_skip_verify = false;
cfg.configure_quic       = pin_private_ca;   /* replaces the backend default */
```

One helper covers both raw picoquic (`moq_pq_threaded`) and pico WT
managed (`moq_pico_wt_managed`).

**Set the server name correctly, or verification cannot pass.** The
helper validates the certificate *chain* AND the *server name*, so the
name the client presents as SNI must match the peer certificate:
- raw `moq_pq_threaded`: `host` is always the dial target. An explicit
  `cfg.sni` is the SNI / verified name and overrides `host`; with `cfg.sni`
  unset, `host` is the fallback SNI / verified name. So set `cfg.sni` to the
  cert's name when dialing by address (or a name that differs from the cert),
  otherwise set `host` to the cert's name (not a bare IP unless the cert has
  that IP SAN).
- pico WT managed: an explicit `cfg.sni` always wins as the verified name;
  otherwise a **DNS** `host` becomes the SNI / verified name. There is no DNS
  name to send for an **IP-literal** `host`, so a verified IP-literal host with
  no explicit `cfg.sni` and no custom `configure_quic` verifier fails `_create`
  with `MOQ_ERR_INVAL` (supply `cfg.sni`). `"localhost"` is only the
  compatibility placeholder for the insecure or caller-customized-verifier
  path, not a general default verified name.

The helper lives in the **picoquic adapter**. Raw `moq_pq_threaded`
consumers already link it (the `adapter-picoquic-threaded` component pulls
in `adapter-picoquic`, and `libmoq5.pc` carries it). **pico WT managed
consumers get it transitively too**: `moq-adapter-pico-wt-managed` links
`moq::adapter-picoquic` PUBLIC (the managed client installs the default
verifier itself), so linking `moq::adapter-pico-wt-managed` — via
`find_package(libmoq5 COMPONENTS adapter-pico-wt-managed)` or the
`libmoq5-pico-wt-managed` pkg-config package — already resolves the helper.
No separate `adapter-picoquic` component is required.

### How a rejection looks (verify it, don't assume)

A rejected/untrusted cert fails the handshake **closed**, and both managed
facades now surface it the same way: as terminal **fatal**. Any client
transport disconnect *before* the MoQ session reaches
`MOQ_SESS_ESTABLISHED` (cert rejection, connection refused, dead peer) is
latched as fatal:
- `wait()` returns `MOQ_ERR_CLOSED` within a bounded time.
- `is_fatal()` is true; `fatal_code()` is `0` for transport/handshake-level
  failures (the connection died before MoQ setup, so there is no MoQ-level
  close code to report).
- pico WT managed additionally keeps `session()` NULL (the session is
  created lazily on WT accept); raw `moq_pq_threaded` created the session at
  create time, so `session()` is non-NULL but never reached
  `MOQ_SESS_ESTABLISHED`.

So the portable check across both facades is `is_fatal()` after a bounded
`wait()`. Do not infer "the cert was fine" from "no error yet" — wait for
an established session or a terminal fatal.

Bottom line: on the picoquic client facades (`moq_pq_threaded` and
`moq_pico_wt_managed`), `insecure_skip_verify = false` DOES verify — the
facade installs the configured backend verifier and fails closed if it cannot.
For raw picoquic, pass `ca_file` to pin a private CA, or call
`moq_picoquic_set_cert_verifier` from `configure_quic` to replace an installed
default with a custom verifier. mbedTLS-only raw embedded builds must use
`ca_file` so the automatic verifier can be installed.

For a service endpoint, an optional TLS group preference applies to both raw
QUIC and WebTransport over picoquic:

```c
moq_endpoint_cfg_t cfg;
moq_endpoint_cfg_init_sized(&cfg, sizeof cfg);
cfg.url = url; /* application's moq_bytes_t connection URL */
cfg.has_preferred_tls_group = true;
cfg.preferred_tls_group = MOQ_TLS_GROUP_X25519;
```

`MOQ_TLS_GROUP_X25519` (`0x001d`) and `MOQ_TLS_GROUP_SECP256R1` (`0x0017`)
are provider-neutral [TLS NamedGroup codepoints (RFC 8446 section 4.2.7)](https://www.rfc-editor.org/rfc/rfc8446#section-4.2.7).
Other nonzero IDs are passed to the provider's availability check. The selected
group moves first while every fallback group stays enabled. This does not
override resumption, guarantee the negotiated group or prevent a
HelloRetryRequest. Certificate trust, ALPN and MoQ version selection are
independent, and the preference also applies in insecure mode.

Absent or false leaves the provider policy unchanged; a partial config pair
is absent too. Selected zero returns `MOQ_ERR_INVAL`. An unavailable group,
another backend, or a picoquic without the public preference operation returns
`MOQ_ERR_UNSUPPORTED` from `moq_endpoint_connect`, with no endpoint returned
and no backend switching. Older unmodified providers remain usable with the
default configuration. The pointer-only initializer covers only the frozen
v0 prefix; use the sized initializer to select a preference.

---

## 6. URL and backend selection for player-style apps

Recommended conventions for an app that exposes MoQ as a URL:

- **`moq://host:port/...` → raw QUIC** (picoquic or mvfst). This is what
  the VLC module registers today (`add_shortcut("moq")`).
- **`https://host/path` → WebTransport**, where the path is the WT
  CONNECT path (e.g. `/moq`). WT carries real HTTP/3 path semantics, so
  reuse them rather than inventing a scheme.
- **Pick the QUIC stack with a module option, not a new scheme.** Prefer
  one option like `:moq-transport=picoquic|pico-wt|mvfst` over a
  proliferation of URL schemes. The scheme says *what* (raw vs WT); the
  option says *which stack*.

Keep transport selection out of the protocol layer: the subscriber /
publisher facades (`moq_sub_*`, `moq_pub_*`) and media parsing are
backend-agnostic and should not change when you switch stacks.

---

## 7. Publisher path

Servers/publishers use the same managed pattern with
`perspective = MOQ_PERSPECTIVE_SERVER` and `cert_path`/`key_path` set.
Inside the pump callback:

- Accept incoming subscribes: on `MOQ_EVENT_SUBSCRIBE_REQUEST`, call
  `moq_session_accept_subscribe(...)`, then open a subgroup and write
  objects (`moq_session_open_subgroup` → `moq_session_write_object` →
  `moq_session_close_subgroup`), or use the `moq_pub_*` publisher facade.
- mvfst servers are multi-connection: inside `on_lane_pump`, iterate the
  lane with `moq_mvfst_lane_next_conn()` and use
  `moq_mvfst_conn_session()` per connection. The picoquic WT managed server is **single-connection** —
  a second WT CONNECT is refused with HTTP 501, and the refused client
  sees a deterministic terminal **fatal** (`wait()` → `MOQ_ERR_CLOSED`,
  `is_fatal()`, `fatal_code()==0`, `session()` NULL), not a silent
  timeout.

References: `examples/mvfst/managed_server.c`, `examples/pico_wt/server.c`.

---

## 8. What "it works" must mean (test before claiming integration)

Do not claim a backend integration works until you have, against a real
endpoint (loopback is fine):

1. **Setup handshake** completes (`MOQ_EVENT_SETUP_COMPLETE`).
2. **Subscribe** is accepted (`MOQ_EVENT_SUBSCRIBE_OK`).
3. **Object delivery** — a real object arrives and matches.
4. **Publisher path** — a server accepts a subscribe and the client
   receives the published object end to end.
5. **Clean close** — `stop()`/`destroy()` with no leaked thread/socket.
6. **Fatal connect failure** — connecting where nothing listens reaches
   a terminal fatal state (does not hang), with no session exposed.
7. **Cert failure** — with verification enabled, a rejected cert reaches
   fatal and exposes no session. Prove the verifier actually ran (e.g. a
   flag set in your verify callback); a no-object timeout is **not**
   proof of why a connection failed.
8. **ASAN** — run the above under AddressSanitizer; managed facades own
   threads and sockets, so teardown is where bugs hide.

The in-tree managed tests exercise exactly this list; mirror them.

---

## 9. Packaging (what you can actually link)

| Artifact | Installed? | Consumption |
|---|---|---|
| `moq-core`, `moq/*.h` core headers | yes | CMake + `pkg-config` (`libmoq5`) |
| `moq-adapter-picoquic`, `moq/picoquic.h` | yes | CMake `find_package(libmoq5 COMPONENTS adapter-picoquic)`; pkg-config via the `libmoq5` package (folds in `-lmoq5-adapter-picoquic` when built with `MOQ_BUILD_ADAPTER_PICOQUIC=ON`) — no standalone `adapter-picoquic` `.pc` |
| `moq-adapter-picoquic-threaded`, `moq/picoquic_threaded.h` | yes, when `MOQ_BUILD_PQ_THREADED=ON` | CMake component `adapter-picoquic-threaded`; pkg-config via the `libmoq5` package (folds in `-lmoq5-adapter-picoquic-threaded`) — no standalone `.pc` |
| `moq-adapter-pico-wt`, `moq/pico_wt.h` | yes | component `adapter-pico-wt` or `.pc` (`libmoq5-pico-wt`); requires picoquic built with `BUILD_HTTP=ON` |
| `moq-adapter-pico-wt-managed`, `moq/pico_wt_managed.h` | yes (experimental), when `MOQ_BUILD_PICO_WT_MANAGED=ON` | component `adapter-pico-wt-managed` or `.pc` (`libmoq5-pico-wt-managed`); pulls in `adapter-pico-wt` |
| `moq-adapter-mvfst`, `moq/mvfst.h` + `.hpp` | yes | CMake `find_package(libmoq5 COMPONENTS adapter-mvfst)` only — **no `.pc` entry** (CMake-only by design; see below) |
| `moq-adapter-proxygen-wt`, `moq/proxygen_wt.hpp` | yes (experimental) | CMake component `adapter-proxygen-wt` only — **no `.pc`** (CMake-only; needs a C++ compiler + a discoverable `proxygen` package). C++ attach (§10) |
| `moq-adapter-proxygen-wt-managed`, `moq/proxygen_wt_managed.h` | yes (experimental), when `MOQ_BUILD_ADAPTER_PROXYGEN=ON` | CMake component `adapter-proxygen-wt-managed` only — **no `.pc`**; managed client facade (`moq_proxygen_wt_managed_t`), pulls in `adapter-proxygen-wt` (§10) |

Implications:

- **`pkg-config` consumers (VLC, FFmpeg via Meson/autotools):** the
  picoquic path is exposed through `libmoq5.pc`, and pico WT through its own
  `libmoq5-pico-wt.pc` / `libmoq5-pico-wt-managed.pc`. **mvfst is CMake-only**
  (no `.pc` — see "Why mvfst is CMake-only" below); a Meson/autotools build
  cannot pull mvfst via `pkg-config`. VLC's MoQ module is gated on
  `libmoq_dep` + `picoquic_dep` for this reason.
- **Where those `.pc` files expect PicoQUIC:** picoquic ships no `.pc`, so
  `libmoq5.pc` and `libmoq5-pico-wt.pc` name its headers and archives
  themselves.
  - Built against an **installed picoquic package**, they carry that
    package's own include and library directories: relative to `${prefix}`
    when it was installed under LibMoQ's prefix, as fixed absolute paths when
    it lives elsewhere (those do not move with the prefix).
  - Built from a **picoquic source tree** (`MOQ_PICOQUIC_SOURCE_DIR`) with a
    prebuilt picotls, LibMoQ installs the libraries it links from both into
    its own `${libdir}`, and neither project's headers. Applications of the
    service need nothing else, through `pkg-config` or
    `find_package(libmoq5 COMPONENTS service)`, and the source trees may go.
    The picoquic adapters' headers (`<moq/picoquic.h>`,
    `<moq/picoquic_threaded.h>`, `<moq/pico_wt.h>`, `<moq/pico_wt_managed.h>`)
    include picoquic's: for those, install picoquic's headers into
    `${prefix}/include`, which the `.pc` names whenever LibMoQ's own
    `CMAKE_INSTALL_INCLUDEDIR` is something else.
  - A distribution that packages picotls itself configures with
    `-DMOQ_INSTALL_PICOTLS=OFF`; the installed package then names the picotls
    archives where they are.
  - With `PICOQUIC_FETCH_PTLS=ON` picotls is not installed, and the `.pc` files
    name its build directory: that install does not outlive the build tree.
- **Windows `pkg-config` files:** on Windows, installed `.pc` files are usable
  as written without rewriting them.
  - Static builds (`BUILD_SHARED_LIBS=OFF`) write `-DMOQ_STATIC` into `Cflags:`
    for every installed `.pc` that links a LibMoQ library directly
    (`libmoq5.pc`, the tier files, `libmoq5-pico-wt.pc` and
    `libmoq5-wtquic*.pc`), inherited via `Requires:` by `libmoq5-service.pc`
    and `libmoq5-pico-wt-managed.pc`.
  - `Libs:` in `libmoq5.pc` and `libmoq5-pico-wt.pc` derives OpenSSL's link
    names from the found library files (`-llibssl -llibcrypto` for MSVC
    `libssl.lib`/`libcrypto.lib`; `-lssl -lcrypto` for MinGW `.dll.a`/`.a`),
    omits `-lpthread` (Win32 threads are used on Windows), and lists the
    Windows system libraries (`ws2_32`, `bcrypt`, `crypt32`, plus OpenSSL's
    `gdi32`, `advapi32`, `user32` on MSVC and `gdi32` on MinGW).
- **CMake consumers:** use `find_package(libmoq5 COMPONENTS ...)` with the
  component names above. mvfst additionally needs a C++ compiler (the
  config errors out otherwise) and a discoverable `mvfst` package.
- **pico_wt WebTransport** requires the picoquic dependency built with
  `BUILD_HTTP=ON` (it ships the h3zero/picowt headers + `picohttp-core`).
- **The managed picoquic facades require source-tree picoquic.** Both
  `MOQ_BUILD_PQ_THREADED` (`moq_pq_threaded_t`) and `MOQ_BUILD_PICO_WT_MANAGED`
  (`moq_pico_wt_managed_t`) implement `moq_endpoint_drain`'s graceful flush from
  picoquic's private stream state, so they must be configured with
  `-DMOQ_PICOQUIC_SOURCE_DIR=/path/to/picoquic`. The installed picoquic CONFIG
  package does not ship that private header; configuration fails early with a
  clear message if the source dir is missing.
- **The managed pico WT facade** installs (experimental) under
  `MOQ_BUILD_PICO_WT_MANAGED=ON` as component `adapter-pico-wt-managed`
  (CMake) or `.pc` (`libmoq5-pico-wt-managed`); expect API churn while
  experimental. **proxygen WT** installs (experimental) under
  `MOQ_BUILD_ADAPTER_PROXYGEN=ON` as the CMake-only components
  `adapter-proxygen-wt` (attach) and `adapter-proxygen-wt-managed`
  (managed `moq_proxygen_wt_managed_t`), neither with a `.pc` (§10).

### Why mvfst is CMake-only

mvfst is intentionally **not** exposed through `pkg-config`, and this is
the honest contract rather than a missing feature:

- mvfst's own dependencies (folly, fizz, wangle, glog, gflags,
  double-conversion, boost, libsodium, …) ship CMake config packages, not
  `.pc` files. A hand-written `libmoq5-mvfst.pc` would have to hard-code
  that entire transitive `-l`/`-L` set with no upstream `.pc` to compose
  against — brittle, version-specific, and wrong the moment a dependency
  moves. The mvfst CMake package resolves all of it via
  `find_dependency(mvfst CONFIG)`.
- The public C++ attach header (`moq/mvfst.hpp`) requires the consumer to
  have mvfst's own headers and a C++ toolchain anyway, so a C-style
  `pkg-config` line cannot stand alone.

Meson/autotools consumers that need mvfst should drive the libmoq build
via CMake and consume `find_package(libmoq5 COMPONENTS adapter-mvfst)`
from a small CMake shim, or vendor the mvfst stack through their own CMake
sub-build. Do not expect a `libmoq5-mvfst.pc`.

---

## 10. proxygen WebTransport: honest current state

proxygen WT offers **two** public surfaces, both **experimental** and
both binding directly to `proxygen::WebTransport` (no moxygen dependency):

1. **Managed client facade** (`moq/proxygen_wt_managed.h`,
   `moq_proxygen_wt_managed_t`) — a C facade that owns the network thread,
   drives the WebTransport CONNECT (manual QUIC/H3 handshake), negotiates
   the MoQ version from the selected WT protocol, creates the session, and
   runs the pump. Same consumer shape as the other managed facades
   (`wait`/`wake`, single-thread-confined session). This is what the
   service endpoint uses for `MOQ_TRANSPORT_BACKEND_PROXYGEN`.
2. **Attach mode** (`moq/proxygen_wt.hpp`, `moq::wt::Adapter`) — for a
   caller that already owns a `proxygen::WebTransport*` + `moq_session_t`
   and runs the proxygen event loop itself: install the adapter as the
   WebTransport handler and drive `service()` on the executor thread.

**Service endpoint:** selecting `MOQ_TRANSPORT_BACKEND_PROXYGEN` (WebTransport
only) routes through the managed facade when built with
`MOQ_BUILD_ADAPTER_PROXYGEN=ON`; it is **explicit-select only** — `AUTO`
WebTransport stays on picoquic WT. proxygen is **client-only**; there is no
server/listen mode.

**Verification posture:** publish **and** receive are **byte-exact through
moqx** in the E2E matrix (catalog + media, both directions). Deterministic
in-tree tests cover the attach adapter, endpoint resolution, and the managed
facade's config/lifecycle, but **not** a full real-proxygen WT-server receive
(the local fake transport does not model proxygen's WT stream-credit), so the
end-to-end receive proof is the E2E moqx cell rather than a local unit test.
proxygen/mvfst are **not run in GitHub CI** (dependency-heavy); they are
exercised locally and in E2E only.

**Interop shims** (peers like moqx map WT streams onto QUIC stream limits and
do not drive proxygen's newer capsule-based WT stream flow control): the
managed facade seeds WT stream credit in both directions — inbound via the H3
egress SETTINGS (`WT_INITIAL_MAX_STREAMS_UNI/BIDI`, so the peer may open
streams to us = receive) and outbound via `H3WtSession::onMaxStreams` (so we
may open streams to the peer = publish). The underlying QUIC stream limits
remain the real bound.

**Packaging:** both surfaces install (experimental; no ABI/API stability
promise) under `MOQ_BUILD_ADAPTER_PROXYGEN=ON` as **CMake-only** components
(`adapter-proxygen-wt` attach, `adapter-proxygen-wt-managed` managed) with
**no `pkg-config`** entry (same posture as mvfst — proxygen/folly are
CMake-native). Consuming the headers pulls in proxygen + folly, which never
leaks into core or any non-proxygen header. A C++ compiler and a discoverable
`proxygen` package are required.

---

## 11. What not to do

- **Do not call `moq_session_*` (or `moq_sub_*`/`moq_pub_*`) from the
  app thread.** Only the pump callback (`on_lane_pump`/`on_pump`) may
  touch the session (wtquic-Network additionally allows posted
  closures on its serial domain). This is the single most common way
  to corrupt state.
- **Do not call `stop()`/`destroy()` from the pump callback or
  `on_activity`.**
- **Do not call session/adapter APIs from `on_activity`** — it is
  signal-only.
- **Do not include internal adapter headers** (`pico_wt_adapter.h`,
  `pico_wt_endpoint.h`, `moq_picoquic.h`, the adapter `src/`). Integrate
  only against the installed/public `moq/*.h` facade headers.
- **Do not depend on test harnesses** (the conformance pairs, fake-WT,
  loopback helpers, `picoquic-test`). They are source-tree-only seams
  and are not installed.
- **Do not treat a no-object timeout as proof of a failure cause.** A
  timeout could be a busy port or a dropped packet — assert the specific
  signal (setup-complete, subscribe-ok, fatal state, a verifier-ran flag)
  you actually mean. (A WT CONNECT refusal is *not* one of these: it is a
  deterministic terminal fatal, so assert `is_fatal()`, not a timeout.)
- **Do not build relay/routing/forwarding logic into the transport
  facade.** Keep the facade owning *transport lifecycle*; keep
  *protocol policy* (which tracks, which subscriptions, forwarding) in
  your app above the session.
- **Do not ship `insecure_skip_verify`.** It is for tests and local
  bring-up only.

---

## 12. Reference: current VLC integration (evidence)

The VLC tree is read-only evidence of what a cold integration looks like
today.

- **Input (active):** `modules/access/moq/moq.c` uses the raw picoquic
  threaded facade (`moq_pq_threaded_t`, `<moq/picoquic_threaded.h>`)
  plus the backend-agnostic subscriber facade (`moq_sub_*`) and media
  parsers. The pump (network thread) runs `moq_sub_*` and fills a
  mutex-protected packet queue; the demux thread drains it after
  `moq_pq_threaded_wait(...)`. Close order is `stop` → `moq_sub_destroy`
  → `destroy`. URL scheme `moq://`, namespace from the URL query
  (`ns=`), `insecure_skip_verify` hardcoded true. There is **no
  transport-selection option** — picoquic-threaded is wired directly.
  Built only when both `libmoq` and `picoquic` are found via
  `pkg-config`.
- **Output/publisher (disabled, stale):**
  `modules/access_output/moq.c` is commented out in its `meson.build`
  ("output module disabled pending adapter migration"). It predates the
  current API (it uses a project-local `moq/adapter.h` abstraction and
  an older `moq_url_parse` argument order) and does not build.

A future backend switch would factor out the picoquic-threaded-specific
touchpoints in `access/moq/moq.c`: the `moq_pq_threaded_t` handle and
`moq_pq_threaded_cfg_t`/`cfg_init`, `..._create`, the `..._session()`
call inside `on_pump`, `..._is_fatal()`/`..._wait()` on the app thread,
and `..._stop()`/`..._destroy()` at close — plus the `on_pump`/
`on_activity` callback signatures, which take the concrete facade type.
Everything above the session accessor (subscriber facade, media parsing,
ES output) is already backend-agnostic. Note the cfg shapes differ
slightly per backend (picoquic uses split `on_pump_ctx`/`on_activity_ctx`;
mvfst uses a single `user_ctx`), so a neutral wrapper must normalize
config and expose a transport-neutral pump handle.

---

## 13. MoQ version & ALPN selection

libmoq is strict about the MoQ wire version (the "profile"). A session
binds to exactly one profile at create time via
`moq_session_cfg_t.version` (`0` = draft-16), and it is immutable
thereafter. There is **no** auto-detection: libmoq never tries several
decoders to guess the version. An unsupported value fails
`moq_session_create` with `MOQ_ERR_UNSUPPORTED`. This build speaks draft-16,
draft-18 and draft-22; `moq_versions_supported()` lists them newest first.

The version is decided by **transport negotiation**:

- **Native MoQ over QUIC** (picoquic raw, mvfst, MsQuic): the QUIC ALPN is
  the version: `moqt-16`, `moqt-18`, `moqt-22`.
- **WebTransport over HTTP/3** (pico_wt, wtquic, proxygen): the QUIC ALPN is
  `h3`; the MoQ version is the WebTransport protocol token the two sides
  agree on (`moqt-22`, `moqt-18`, `moqt-16`), offered in preference order.

What each managed facade does with an offer:

| Facade | Offer |
| --- | --- |
| `moq_pq_threaded_t` | `alpn_list`: a client creates its session once the handshake picked an ALPN; a server selects per connection. Without a list, the single `moqt-16`. |
| `moq_mvfst_managed_t` | Exact version: one ALPN; a multi-entry offer is `MOQ_ERR_UNSUPPORTED` (the session is created before TLS). |
| `moq_msquic_managed_t` | Client: one ALPN (`cfg.version`). Server: one ALPN or an ordered `versions` list, selected per connection. |
| `moq_pico_wt_managed_t` | `wt_protocols`: client sends the offer in preference order (a 2xx without `WT-Protocol` means draft-16 if `moqt-16` was offered, fatal otherwise). Server matches a client offer in the client's order and refuses no-overlap with HTTP 501; a client with no offer (or an empty one) gets draft-16 with no `WT-Protocol` only when `wt_protocols` names `moqt-16`, and is refused otherwise. Without a list, every client gets draft-16. |
| `moq_wtquic_msquic_managed_t` | `wt_protocols`: client sends the offer in preference order (same draft-16 rule for a 2xx without `WT-Protocol`). Server matches a client offer in the client's order and refuses no-overlap with HTTP 400; a client with no offer (or an empty one) gets draft-16 with no `WT-Protocol` only when `wt_protocols` names `moqt-16`, and is refused with HTTP 400 otherwise. |
| `moq_proxygen_wt_managed_t` | Client only (`alpn_list`): WebTransport protocol offer in preference order; the selected token decides the session version. |

The service endpoint builds the offer for you. Its AUTO policy offers every
supported version, newest first ({22, 18, 16}).
`moq_endpoint_cfg_t.preferred_version` moves a supported version to the front
(set it after `moq_endpoint_cfg_init_sized()`); a LIST or EXACT policy states
the order outright. The mvfst and MsQuic facades create their
session before the handshake, so they accept only a single offered version:
an AUTO offer through them is `MOQ_ERR_UNSUPPORTED` at create rather than
silently narrowed.

**Draft-22 needs a transport binding.** Before a draft-22 session starts it
must be told how it is carried (`moq_session_bind_transport()`): raw QUIC or
WebTransport, the QUIC DATAGRAM facts, and, for a raw-QUIC client, the
authority and path its SETUP sends. Managed facades that admit the configuration
bind for you from their target configuration (the service supplies its URL
target); WT servers use the accepted CONNECT target. Draft-16 and draft-18
accept the same binding optionally, and the managed facades bind them too,
so a raw-QUIC client names its URI target in SETUP on every draft. The Network.framework
facade refuses creation on every draft and never reaches this binding path.
Most attach-mode hosts bind themselves; direct MsQuic binds at CONNECTED. See
[adapters.md](adapters.md#transport-binding).

Attach-mode hosts own the handshake and therefore know the negotiated
version: set `cfg.version` to match the ALPN or WebTransport token. libmoq
cannot infer it.

Legacy peers: drafts up to 14 used the `moq-00` ALPN and carried a version
list inside the client's setup message. Draft-16 removed the version list
(ALPN is the sole version surface), so such a setup is rejected by the
strict parser. The server emits an advisory close reason noting the bytes
look like a legacy version-list setup and that draft-16 negotiates the
version via ALPN (expecting `moqt-16`), pointing at the likely ALPN
mismatch.
