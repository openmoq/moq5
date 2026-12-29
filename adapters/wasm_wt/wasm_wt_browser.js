// Browser side of moq_wasm_wt_managed (see wasm_wt_managed.c): carries a libmoq
// session over the browser's WebTransport API. Linked with --js-library.
//
// Every libmoq callback below runs on the page's one thread. The C side owns
// stream ids' meaning only through the transport bridge; the ids here are
// opaque keys, unique for the connection and never reused.
mergeInto(LibraryManager.library, {
  moq_wasm_wt_js_supported: function () {
    return (typeof WebTransport !== 'undefined') ? 1 : 0;
  },

  moq_wasm_wt_js_connect: function (m, urlPtr, protoPtr) {
    var M = Module;
    var url = UTF8ToString(urlPtr);
    var protocols = UTF8ToString(protoPtr).split(',')
      .map(function (s) { return s.trim().replace(/^"|"$/g, ''); })
      .filter(function (s) { return s.length > 0; });
    M.moqWasmWt = M.moqWasmWt || { conns: {} };
    var c = { wt: null, nextId: 1, streams: {}, timer: null, timerAt: 0, dead: false, dgw: null };
    M.moqWasmWt.conns[m] = c;

    function cstr(s) {
      var b = new TextEncoder().encode(s);
      var p = M._moq_wasm_wt_alloc(b.length + 1);
      HEAPU8.set(b, p);
      HEAPU8[p + b.length] = 0;
      return p;
    }
    function sleep(ms) { return new Promise(function (r) { setTimeout(r, ms); }); }
    function errCode(e) { return (e && typeof e.streamErrorCode === 'number') ? e.streamErrorCode : 0; }

    // Hands a chunk of a peer stream to libmoq, honouring its backpressure: a
    // WOULD_BLOCK (-8) took the bytes but wants a pause, an INPUT_NOT_CONSUMED
    // (-15) took nothing and wants the same chunk again; both wait until the
    // stream has no pending work.
    async function deliver(id, kind, u8, fin) {
      var p = M._moq_wasm_wt_alloc(u8.length);
      HEAPU8.set(u8, p);
      try {
        for (;;) {
          var rc = M._moq_wasm_wt_on_stream_bytes(m, id, kind, p, u8.length, fin ? 1 : 0);
          // Anything but success or the two flow-control answers is a fatal result for the session: say so.
          if (rc < 0 && rc !== -8 && rc !== -15) console.warn('[moq wasm_wt] stream ' + id + ' (' + (kind ? 'bidi' : 'uni') + ') bytes=' + u8.length + ' fin=' + fin + ' -> result ' + rc);
          if (rc !== -8 && rc !== -15) return;
          do {
            await sleep(2);
            if (c.dead) return;
          } while (M._moq_wasm_wt_stream_pending(m, id));
          if (rc === -8) return;       // the bytes were taken; only the pause was asked for
        }
      } finally { M._moq_wasm_wt_free(p); }
    }

    // Reads a peer stream, or the peer's half of a bidirectional one, into
    // libmoq. Every stream's reads go through deliver, so a stream we opened
    // pauses under backpressure exactly like one the peer opened. Once the
    // page stops reading (moq_wasm_wt_js_stop) nothing more is delivered: the
    // cancelled reader ends as if the peer had sent a FIN, but the peer sent
    // none.
    var PIECE = 65536;
    async function readLoop(id, readable, kind) {
      var e = c.streams[id];
      var r = readable.getReader();
      e.r = r;
      if (e.stopped) r.cancel(e.stopped).catch(function () {});
      try {
        for (;;) {
          var res = await r.read();
          if (c.dead || e.stopped) return;
          if (res.done) { await deliver(id, kind, new Uint8Array(0), true); return; }
          // In pieces: libmoq may keep all of one, against its receive budget.
          for (var at = 0; at < res.value.length; at += PIECE) {
            await deliver(id, kind, res.value.subarray(at, at + PIECE), false);
            if (c.dead || e.stopped) return;
          }
        }
      } catch (err) {
        if (!c.dead) M._moq_wasm_wt_on_stream_reset(m, id, errCode(err));
      } finally {
        e.readDone = true;
        c.retire(id);
      }
    }
    c.readLoop = readLoop;

    // A stream's record: w writes our half (null on a peer's unidirectional
    // stream) and r reads the peer's half; readDone and writeDone say a half
    // has ended (a missing half counts as ended). queued and writes count the
    // bytes and the writes handed to w that it has not finished; full says a
    // write was refused at the bound; closing, that our FIN is queued;
    // aborting, that the page reset our half; stopped, the reason the page
    // stopped reading the peer's half with.
    c.record = function (w, readDone, writeDone) {
      return { w: w, r: null, readDone: readDone, writeDone: writeDone, queued: 0, writes: 0,
               full: false, closing: false, aborting: false, stopped: null };
    };

    // A stream's record is dropped once both of its halves have ended, so the
    // registry holds only live streams. A stream the page stopped reading is
    // then reported finished: after the stop the browser shows neither the
    // peer's FIN nor its reset, so this is the only end libmoq can learn of.
    c.retire = function (id) {
      var e = c.streams[id];
      if (!e || !e.readDone || !e.writeDone) return;
      delete c.streams[id];
      if (e.stopped && !c.dead) M._moq_wasm_wt_on_stream_terminal(m, id);
    };

    // Each stream holds at most QUEUE_BYTES, or QUEUE_WRITES writes, in its
    // writer; past that a write is refused and the bridge keeps the data, in
    // its own priority order, until moq_wasm_wt_on_writable. Below the bound
    // a write is taken whole, so one large object still goes. The writer's
    // own desiredSize is not the bound: a WebTransport send stream counts
    // writes against a high-water mark of one (the Streams default, which W3C
    // WebTransport keeps), so it would allow a single write at a time.
    var QUEUE_BYTES = 64 * 1024, QUEUE_WRITES = 64;
    c.atBound = function (e) { return e.queued >= QUEUE_BYTES || e.writes >= QUEUE_WRITES; };

    // A write handed to the writer has finished. A refused write is waiting
    // when full is set: once the stream is below its bound libmoq is told it
    // can write again, once per refusal.
    c.written = function (e, len) {
      e.queued -= len;
      e.writes--;
      if (e.full && !e.writeDone && !c.dead && !c.atBound(e)) {
        e.full = false;
        M._moq_wasm_wt_on_writable(m);
      }
    };

    // Our half of a stream failed. The browser fails the writer, whether or
    // not a write is pending, when the peer sends STOP_SENDING (a
    // WebTransportError of source "stream" with the peer's code, W3C
    // WebTransport 7.5) and when the session ends (source "session"; the
    // session's own end reports that). The stop is reported once, by
    // whichever of a write and the writer's closed promise shows it first,
    // and the half takes nothing more. A half the page reset reports nothing.
    c.sendFailed = function (id, e, err) {
      if (c.dead || e.aborting || e.writeDone) return;
      e.writeDone = true;
      if (!(err && err.source === 'session')) M._moq_wasm_wt_on_stream_stop(m, id, errCode(err));
      c.retire(id);
    };

    c.watch = function (id, e) {
      e.w.closed.then(null, function (err) { c.sendFailed(id, e, err); });
    };

    async function acceptLoop(readable, kind) {
      var r = readable.getReader();
      try {
        for (;;) {
          var res = await r.read();
          if (res.done || c.dead) return;
          var id = c.nextId++;
          var e = c.record(kind ? res.value.writable.getWriter() : null, false, !kind);
          c.streams[id] = e;
          if (kind) { c.watch(id, e); readLoop(id, res.value.readable, 1); }
          else readLoop(id, res.value, 0);
        }
      } catch (e) { /* the connection ended; closed handles it */ }
    }

    async function datagramLoop() {
      var r = c.wt.datagrams.readable.getReader();
      try {
        for (;;) {
          var res = await r.read();
          if (res.done || c.dead) return;
          var p = M._moq_wasm_wt_alloc(res.value.length);
          HEAPU8.set(res.value, p);
          M._moq_wasm_wt_on_datagram(m, p, res.value.length);
          M._moq_wasm_wt_free(p);
        }
      } catch (e) { /* ended with the connection */ }
    }

    try {
      // HTTP/3 only: the facade binds the session as WebTransport over HTTP/3,
      // so a browser that could fall back to HTTP/2 must not.
      var options = { requireUnreliable: true };
      if (protocols.length) options.protocols = protocols;
      // A relay with a self-signed certificate (local testing) is trusted by pinning its hash: the page sets
      // Module.moqWasmWtCertHashes = [{algorithm: 'sha-256', value: <ArrayBuffer>}] before opening a connection. The
      // browser accepts this only for a certificate valid for 14 days or less (an ECDSA P-256 key); otherwise it is ignored.
      if (M.moqWasmWtCertHashes) options.serverCertificateHashes = M.moqWasmWtCertHashes;
      c.wt = new WebTransport(url, options);
    } catch (e) {
      setTimeout(function () { if (!c.dead) M._moq_wasm_wt_on_failed(m, 1); }, 0);
      return;
    }
    c.wt.ready.then(function () {
      if (c.dead) return;
      var dgramMax = (c.wt.datagrams && c.wt.datagrams.maxDatagramSize) || 0;
      if (dgramMax) c.dgw = c.wt.datagrams.writable.getWriter();
      var pp = cstr(c.wt.protocol || '');
      M._moq_wasm_wt_on_ready(m, pp, dgramMax ? 1 : 0);
      M._moq_wasm_wt_free(pp);
      if (c.dead) return;
      acceptLoop(c.wt.incomingUnidirectionalStreams, 0);
      acceptLoop(c.wt.incomingBidirectionalStreams, 1);
      if (dgramMax) datagramLoop();
    }, function () { if (!c.dead) M._moq_wasm_wt_on_failed(m, 2); });
    c.wt.closed.then(function (info) {
      console.warn('[moq wasm_wt] connection closed: code=' + (info && info.closeCode) + ' reason=' + JSON.stringify(info && info.reason));
      if (!c.dead) M._moq_wasm_wt_on_closed(m, (info && info.closeCode) | 0, 1);
    }, function (e) {
      console.warn('[moq wasm_wt] connection failed: ' + e + ' (url ' + url + ', protocols ' + JSON.stringify(protocols) + ', pinned certificate ' + (M.moqWasmWtCertHashes ? 'yes' : 'no') + ')');
      if (!c.dead) M._moq_wasm_wt_on_closed(m, 0, 0);
    });
  },

  // Creates an outgoing stream and reports the result to the facade, which
  // hands the stream to libmoq only once it exists. waitUntilAvailable asks a
  // browser to wait for the peer's stream credit; one that refuses instead (a
  // NetworkError, or the specification's QuotaExceededError) is retried by
  // the facade. A refusal because the session ended is not reported: the
  // session's own end is. A stream that arrives after the facade or the page
  // gave up on it is disposed of here.
  moq_wasm_wt_js_create_stream: function (m, bidi) {
    var c = Module.moqWasmWt.conns[m];
    var id = c.nextId++;
    var dispose = function (s) {
      try { (bidi ? s.writable : s).abort(); } catch (err) {}
      if (bidi) { try { s.readable.cancel(); } catch (err) {} }
    };
    var options = { waitUntilAvailable: true };
    var create = bidi ? c.wt.createBidirectionalStream(options) : c.wt.createUnidirectionalStream(options);
    create.then(function (s) {
      if (c.dead) { dispose(s); return; }
      var e = c.record((bidi ? s.writable : s).getWriter(), !bidi, false);
      c.streams[id] = e;
      if (!Module._moq_wasm_wt_on_stream_created(m, id, bidi)) {
        delete c.streams[id];
        e.w.releaseLock();
        dispose(s);
        return;
      }
      c.watch(id, e);
      if (bidi) c.readLoop(id, s.readable, 1);   // the peer's half
    }, function (err) {
      if (c.dead) return;
      var name = err && err.name;
      if (name === 'InvalidStateError') return;
      var retryable = name === 'NetworkError' || name === 'QuotaExceededError';
      if (!retryable) console.warn('[moq wasm_wt] stream creation refused: ' + err);
      Module._moq_wasm_wt_on_stream_create_failed(m, id, bidi, retryable ? 1 : 0);
    });
    return id;
  },

  // Hands a write to our half of the stream: 0 when it was taken, 1 when the
  // stream is at its bound (moq_wasm_wt_on_writable follows once it drains),
  // 2 when the half has ended or failed. A taken write's bytes are copied
  // before this returns, so the caller's buffer (an rcbuf payload included)
  // is free again at once; a refused one is not copied. The writer keeps the
  // writes in order and the FIN's close behind them.
  moq_wasm_wt_js_write: function (m, id, p, len, fin) {
    var c = Module.moqWasmWt.conns[m];
    var e = c && c.streams[id];
    if (!e || !e.w || e.writeDone || e.closing || e.aborting) return 2;
    if (len && c.atBound(e)) { e.full = true; return 1; }
    if (len) {
      var data = HEAPU8.slice(p, p + len);
      e.queued += len;
      e.writes++;
      e.w.write(data).then(function () { c.written(e, len); },
                           function (err) { c.sendFailed(id, e, err); c.written(e, len); });
    }
    if (fin) {
      e.closing = true;
      e.w.close().then(function () { e.writeDone = true; c.retire(id); },
                       function (err) { c.sendFailed(id, e, err); });
    }
    return 0;
  },

  moq_wasm_wt_js_reset: function (m, id, code) {
    var c = Module.moqWasmWt.conns[m];
    var e = c && c.streams[id];
    if (!e || !e.w || e.writeDone || e.aborting) return;
    // The stream error code travels only in a WebTransportError: any other
    // abort reason resets with code 0 (W3C WebTransport, send stream abort).
    var reason = new WebTransportError('', { source: 'stream', streamErrorCode: code >>> 0 });
    var ended = function () { e.writeDone = true; c.retire(id); };
    // Resetting discards the queued writes.
    e.aborting = true;
    e.w.abort(reason).then(ended, ended);
  },

  moq_wasm_wt_js_stop: function (m, id, code) {
    var c = Module.moqWasmWt.conns[m];
    var e = c && c.streams[id];
    if (!e || e.readDone || e.stopped) return;
    // As for a reset: the code travels only in a WebTransportError. A reader
    // not yet started is cancelled when it starts.
    e.stopped = new WebTransportError('', { source: 'stream', streamErrorCode: code >>> 0 });
    if (e.r) e.r.cancel(e.stopped).catch(function () {});
  },

  moq_wasm_wt_js_datagram: function (m, p, len) {
    var c = Module.moqWasmWt.conns[m];
    if (!c || !c.dgw) return;
    c.dgw.write(HEAPU8.slice(p, p + len)).catch(function () {});
  },

  moq_wasm_wt_js_datagram_max: function (m) {
    var c = Module.moqWasmWt.conns[m];
    return (c && c.wt && c.wt.datagrams && c.wt.datagrams.maxDatagramSize) | 0;
  },

  moq_wasm_wt_js_close: function (m, code) {
    var c = Module.moqWasmWt.conns[m];
    if (c && c.wt) { try { c.wt.close({ closeCode: code >>> 0 }); } catch (err) {} }
  },

  moq_wasm_wt_js_schedule: function (m, delayMs) {
    var c = Module.moqWasmWt.conns[m];
    if (!c || c.dead) return;
    var at = performance.now() + delayMs;
    if (c.timer !== null && c.timerAt <= at) return;     // an earlier wake is already pending
    if (c.timer !== null) clearTimeout(c.timer);
    c.timerAt = at;
    c.timer = setTimeout(function () {
      c.timer = null;
      if (!c.dead) Module._moq_wasm_wt_on_timer(m);
    }, delayMs);
  },

  moq_wasm_wt_js_release: function (m) {
    var conns = Module.moqWasmWt && Module.moqWasmWt.conns;
    var c = conns && conns[m];
    if (!c) return;
    c.dead = true;
    if (c.timer !== null) clearTimeout(c.timer);
    if (c.wt) { try { c.wt.close(); } catch (err) {} }
    delete conns[m];
  },
});
