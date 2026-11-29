# C++ player consumer

A cold consumer of an installed libmoq SDK that uses `<moq/media_player.hpp>`
through public targets only (`moq::cpp` and `moq::service`). Like every
service-tier consumer it needs an installed picoquic package built with
`-DBUILD_HTTP=ON` (it exports `picoquic::picohttp-core`), of the same source
revision the SDK was built against:

    cmake -S bindings/cpp/tests/player_consumer -B build/player-consumer \
      "-DCMAKE_PREFIX_PATH=<sdk install>;<picoquic install>" \
      -DMOQ_PICOTLS_PREFIX=<picotls>/build -DPTLS_INCLUDE_DIR=<picotls>/include \
      -DOPENSSL_ROOT_DIR=/opt/homebrew/opt/openssl@3
    cmake --build build/player-consumer
    build/player-consumer/moq_player_consumer_test

Endpoint inputs use the public C `moq_endpoint_cfg_t` inside the receiver
configuration. To select a TLS group preference, initialize the full struct
with `moq_endpoint_cfg_init_sized(&cfg, sizeof cfg)`, then set
`has_preferred_tls_group = true` and `preferred_tls_group` to a uint16 value
such as `MOQ_TLS_GROUP_X25519` or `MOQ_TLS_GROUP_SECP256R1`. Absence leaves the
provider's policy unchanged. Unknown nonzero IDs pass through; selected zero
is `MOQ_ERR_INVAL`, and an unavailable group, provider capability or backend
is `MOQ_ERR_UNSUPPORTED`. The preference retains fallback groups and does not
switch backends, guarantee the negotiated group or prevent HelloRetryRequest.
Certificate trust remains independent.

CTest runs it as `cpp_player_install_consumer`
(`run_player_install_consumer.sh`): it installs a BUILD_HTTP picoquic and
libmoq into a test-owned prefix, in the parent tree's library type, and
builds this project against that prefix only. A build-tree consumer in
source-mode picoquic has no picohttp-core package to find, so the test
always goes through an install.
