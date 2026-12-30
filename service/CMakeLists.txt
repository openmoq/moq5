include("${PROJECT_SOURCE_DIR}/cmake/MoqComponentExports.cmake")

# moq-service — the service tier (moq_endpoint_t + media receiver/sender).
# Severable: lower tiers build and work without it; the core stays sans-I/O
# and all threading lives here.

set(MOQ_MEDIA_SENDER_SOURCES
    src/media_sender.c
    src/media_sender_catalog.c
    src/media_sender_complete.c
    src/media_sender_locmaf.c
    src/media_sender_mpeg2ts.c
    src/media_sender_pump.c
    src/media_sender_timeline.c
    src/media_sender_tracks.c
    src/media_sender_write.c
)
set(MOQ_MEDIA_SENDER_TEST_SOURCES ${MOQ_MEDIA_SENDER_SOURCES}
    src/media_sender_testing.c)

add_library(moq-service
    src/endpoint.c
    src/endpoint_uri.c
    src/media_auth.c
    src/media_receiver.c
    src/media_receiver_order.c
    src/media_merge.c
    ${MOQ_MEDIA_SENDER_SOURCES}
)

add_library(moq::service ALIAS moq-service)

target_include_directories(moq-service
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_link_libraries(moq-service PUBLIC moq::core moq::msf)
target_compile_features(moq-service PUBLIC c_std_11)

# Managed transport facades: linked when built, otherwise the connect path
# returns MOQ_ERR_UNSUPPORTED (severability -- never an accidental link
# failure). The endpoint adds the service-tier contracts on top of them.
find_package(Threads REQUIRED)
target_link_libraries(moq-service PUBLIC Threads::Threads)
set(_MOQ_SERVICE_FACADE_DEFS "")
set(_MOQ_SERVICE_FACADE_LIBS "")
if(MOQ_BUILD_PQ_THREADED)
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_PQ_THREADED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-picoquic-threaded
                                         moq::adapter-picoquic)
endif()
if(MOQ_BUILD_PICO_WT_MANAGED)
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_PICO_WT_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-pico-wt-managed)
    if(NOT MOQ_BUILD_PQ_THREADED)
        # The cert-verifier helper lives in the base picoquic adapter.
        list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-picoquic)
    endif()
endif()
if((MOQ_BUILD_PQ_THREADED OR MOQ_BUILD_PICO_WT_MANAGED) AND
   MOQ_ADAPTER_PICOQUIC_VERIFY_BACKEND STREQUAL "openssl")
    # The service honours its application certificate callback only when the
    # selected picoquic TLS provider can apply it. PRIVATE implementation
    # capability, mirrored into the white-box tests through
    # _MOQ_SERVICE_FACADE_DEFS; not consumer configuration.
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_PICOQUIC_CERT_CALLBACK=1)
endif()
if(MOQ_BUILD_WASM_WT_MANAGED)
    # WebTransport through the browser's own API (Emscripten builds only; see
    # adapters/wasm_wt). AUTO WebTransport resolves here when no pico_wt is
    # built. No pkg-config: a browser build is consumed as CMake targets.
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_WASM_WT_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-wasm-wt-managed)
endif()
if(MOQ_BUILD_ADAPTER_MVFST)
    # RAW_QUIC over Meta's mvfst (exact-version only; see src/endpoint.c). The
    # managed C facade lives in moq::adapter-mvfst -- there is no separate
    # -managed target. CMake-only: mvfst/folly/fizz ship no pkg-config, so this
    # backend is NOT advertised in libmoq5-service.pc (see below).
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_MVFST_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-mvfst)
endif()
if(MOQ_BUILD_MSQUIC_MANAGED)
    # RAW_QUIC over MsQuic (exact-version, lane pump API; see src/endpoint.c).
    # Opt-in only: reached by an explicit backend = MSQUIC, never by AUTO --
    # picoquic stays the default/preferred RAW_QUIC facade. CMake-only: MsQuic
    # ships its own CMake package (msquic::msquic) but no libmoq5 pkg-config, so
    # this backend is NOT advertised in libmoq5-service.pc (see below).
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_MSQUIC_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-msquic-managed)
endif()
if(MOQ_BUILD_ADAPTER_PROXYGEN)
    # WebTransport over proxygen (multi-version negotiation; see src/endpoint.c).
    # The managed C facade is moq::adapter-proxygen-wt-managed. CMake-only:
    # proxygen/folly/fizz ship no pkg-config, so this backend is NOT advertised
    # in libmoq5-service.pc (see below).
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_PROXYGEN_WT_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-proxygen-wt-managed)
endif()
if(MOQ_BUILD_WTQUIC_NETWORK_MANAGED)
    # WebTransport over wtquic's Network.framework backend (real multi-version
    # negotiation, lane pump API; Apple/client-only -- the adapter option is a
    # FATAL error off Apple, so this gate never fires elsewhere). Opt-in only:
    # reached by an explicit backend = WTQUIC_NETWORK, never by AUTO --
    # pico_wt stays the default/preferred WEBTRANSPORT facade. Advertised in
    # libmoq5-service.pc via libmoq5-wtquic-network-managed (wtquic ships
    # pkg-config, unlike the C++ stacks).
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_WTQUIC_NETWORK_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-wtquic-network-managed)
endif()
if(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED)
    # WebTransport over wtquic's MsQuic backend (real multi-version negotiation,
    # lane pump API; cross-platform, client-only). Opt-in only: reached by an
    # explicit backend = WTQUIC_MSQUIC, never by AUTO -- pico_wt stays the
    # default/preferred WEBTRANSPORT facade. Advertised in libmoq5-service.pc via
    # libmoq5-wtquic-msquic-managed (wtquic ships pkg-config, unlike the C++
    # stacks; its wtquic-msquic dependency carries the MsQuic search path).
    list(APPEND _MOQ_SERVICE_FACADE_DEFS MOQ_SERVICE_HAVE_WTQUIC_MSQUIC_MANAGED=1)
    list(APPEND _MOQ_SERVICE_FACADE_LIBS moq::adapter-wtquic-msquic-managed)
endif()
# MPEG-2 TS packaging (draft-gregoire-moq-msfts): the sender's packetizer and
# the receiver's reorder window come from moq::mpeg2ts when it is in the
# build. Without it the TS service entry points return MOQ_ERR_UNSUPPORTED
# and TS tracks have no delivery path; the ABI is the same either way.
# Linked privately: no service header includes <moq/mpeg2ts.h>.
set(_MOQ_SERVICE_TS_DEFS "")
set(_MOQ_SERVICE_TS_LIBS "")
if(TARGET moq::mpeg2ts)
    set(_MOQ_SERVICE_TS_DEFS MOQ_SERVICE_HAVE_MPEG2TS=1)
    set(_MOQ_SERVICE_TS_LIBS moq::mpeg2ts)
endif()
# LOCMAF packaging (versions 0.3 and 0.4, draft-einarsson-moq-locmaf-01 and
# -02): the receiver's decoding stage and the sender's encoder come from
# moq::locmaf when it is in the build. Without it LOCMAF tracks have no
# delivery path and the sender refuses them (MOQ_ERR_UNSUPPORTED); the ABI is
# the same either way.
set(_MOQ_SERVICE_LM_DEFS "")
set(_MOQ_SERVICE_LM_LIBS "")
set(_MOQ_SERVICE_LM_SOURCES "")
if(TARGET moq::locmaf)
    set(_MOQ_SERVICE_LM_DEFS MOQ_SERVICE_HAVE_LOCMAF=1)
    set(_MOQ_SERVICE_LM_LIBS moq::locmaf)
    set(_MOQ_SERVICE_LM_SOURCES src/media_receiver_locmaf.c)
    target_sources(moq-service PRIVATE ${_MOQ_SERVICE_LM_SOURCES})
endif()
# The media player (<moq/media_player.h>) composes the receiver with the
# playback engine, so it is built when the engine is.
if(TARGET moq::playback)
    target_sources(moq-service PRIVATE src/media_player.c)
    target_link_libraries(moq-service PUBLIC moq::playback)
endif()
target_compile_definitions(moq-service PRIVATE ${_MOQ_SERVICE_FACADE_DEFS}
                                               ${_MOQ_SERVICE_TS_DEFS}
                                               ${_MOQ_SERVICE_LM_DEFS})
target_link_libraries(moq-service PUBLIC ${_MOQ_SERVICE_FACADE_LIBS}
                                          ${_MOQ_SERVICE_TS_LIBS}
                                          ${_MOQ_SERVICE_LM_LIBS})

set_target_properties(moq-service PROPERTIES
    C_VISIBILITY_PRESET hidden
    OUTPUT_NAME moq5-service
    EXPORT_NAME service
)

if(TARGET moq::playback)
    install(DIRECTORY include/moq
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
        FILES_MATCHING PATTERN "*.h")
else()
    install(DIRECTORY include/moq
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
        FILES_MATCHING PATTERN "*.h"
        PATTERN "media_player.h" EXCLUDE)
endif()

# pkg-config: a standalone libmoq5-service.pc so Meson/autotools/VLC-style
# consumers can `pkg-config --cflags --libs libmoq5-service` (or Meson
# `dependency('libmoq5-service')`) without CMake COMPONENTS. NOT folded into
# libmoq5.pc -- the service tier is an optional higher-level component, like the
# WT adapter packages. The CMake find_package(libmoq5 COMPONENTS service) path
# above is unaffected.
#
# Requires: libmoq5 (always; pulls core/codec + the picoquic raw-QUIC facade libs
# when built) plus libmoq5-pico-wt-managed when the managed WebTransport facade
# was compiled in, so its static deps come through.
#
# When the service is built WITH the mvfst OR proxygen backend, the .pc is NOT
# generated or installed at all: a static moq-service then references
# moq_mvfst_managed_* / moq_proxygen_wt_managed_* from endpoint.c.o, whose link
# chain is mvfst/proxygen/folly/fizz -- a C++ CMake-config stack with no
# pkg-config representation. A `pkg-config --libs libmoq5-service` build would
# fail to link. Rather than advertise an unlinkable library, an mvfst/proxygen-
# enabled service is CMake-only (find_package(libmoq5 COMPONENTS service) links
# the managed adapter). pkg-config consumers must use a service build without
# those C++ backends. (A future split could keep a pkg-config-linkable
# picoquic-only service.) MsQuic is the same story: msquic::msquic is a CMake
# package with no pkg-config, so an MsQuic-enabled service is CMake-only too.
if(NOT MOQ_BUILD_ADAPTER_MVFST AND NOT MOQ_BUILD_ADAPTER_PROXYGEN
   AND NOT MOQ_BUILD_MSQUIC_MANAGED)
    set(LIBMOQ_SERVICE_PC_REQUIRES "libmoq5")
    if(MOQ_BUILD_PICO_WT_MANAGED)
        string(APPEND LIBMOQ_SERVICE_PC_REQUIRES " libmoq5-pico-wt-managed")
    endif()
    if(MOQ_BUILD_WTQUIC_NETWORK_MANAGED)
        # wtquic ships pkg-config (wtquic-network), so an NF-enabled service
        # stays pkg-config-linkable -- unlike the CMake-only C++ backends.
        string(APPEND LIBMOQ_SERVICE_PC_REQUIRES " libmoq5-wtquic-network-managed")
    endif()
    if(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED)
        # wtquic ships pkg-config (wtquic-msquic), so an MsQuic-WebTransport
        # service stays pkg-config-linkable -- the wtquic-msquic dependency
        # carries the MsQuic search path, unlike the CMake-only msquic::msquic
        # package the DIRECT MsQuic backend pulls in.
        string(APPEND LIBMOQ_SERVICE_PC_REQUIRES " libmoq5-wtquic-msquic-managed")
    endif()

    # Relocatable prefix: ascend (libdir depth + 1) levels from
    # <prefix>/<libdir>/pkgconfig back to <prefix> (handles lib, lib64, multiarch).
    string(REPLACE "/" ";" _svc_pc_libdir_parts "${CMAKE_INSTALL_LIBDIR}")
    list(LENGTH _svc_pc_libdir_parts _svc_pc_libdir_depth)
    math(EXPR _svc_pc_ascents "${_svc_pc_libdir_depth} + 1")
    set(LIBMOQ_SERVICE_PC_UP "..")
    foreach(_svc_pc_i RANGE 2 ${_svc_pc_ascents})
        string(APPEND LIBMOQ_SERVICE_PC_UP "/..")
    endforeach()

    configure_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/cmake/libmoq5-service.pc.in
        ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-service.pc
        @ONLY)

    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-service.pc
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)
endif()

# Keep the existing consumer closure on the actual target for both static and
# shared consumers. Each optional facade retains its own component export set.
moq_export_component(moq-service service libmoq5ServiceTargets)

target_compile_definitions(moq-service PRIVATE MOQ_BUILDING)

if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    target_compile_options(moq-service PRIVATE -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
elseif(MSVC)
    target_compile_options(moq-service PRIVATE $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:/WX>)
endif()

if(MOQ_BUILD_TESTS)
    add_executable(test_media_auth tests/test_media_auth.c src/media_auth.c)
    target_include_directories(test_media_auth PRIVATE include src)
    target_link_libraries(test_media_auth PRIVATE moq::core)
    target_compile_features(test_media_auth PRIVATE c_std_11)
    target_compile_definitions(test_media_auth PRIVATE MOQ_BUILDING)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_media_auth PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME media_auth COMMAND test_media_auth)
    set_tests_properties(media_auth PROPERTIES TIMEOUT 10)

    # The receiver's in-group ordering stage is internal: the test compiles
    # its source directly, so nothing is exported for it.
    add_executable(test_media_receiver_order
        tests/test_media_receiver_order.c src/media_receiver_order.c)
    target_include_directories(test_media_receiver_order PRIVATE src)
    target_link_libraries(test_media_receiver_order PRIVATE moq::core)
    target_compile_features(test_media_receiver_order PRIVATE c_std_11)
    target_compile_definitions(test_media_receiver_order PRIVATE MOQ_BUILDING)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_media_receiver_order PRIVATE
            -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME media_receiver_order COMMAND test_media_receiver_order)
    set_tests_properties(media_receiver_order PROPERTIES TIMEOUT 10)

    # The two-path merge needs the MPEG-TS reorder window.
    if(TARGET moq::mpeg2ts)
        add_executable(test_media_merge tests/test_media_merge.c)
        target_link_libraries(test_media_merge PRIVATE moq::service)
        target_include_directories(test_media_merge PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_media_merge PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME media_merge COMMAND test_media_merge)
        set_tests_properties(media_merge PROPERTIES TIMEOUT 10)
    endif()

    # White-box target: the resolution layer is internal (endpoint_internal.h,
    # not installed); tests compile the sources directly so the internal
    # symbols stay un-exported in the shared library (same pattern as
    # moq-core-test-internals).
    add_library(moq-service-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
    target_include_directories(moq-service-test-internals
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_link_libraries(moq-service-test-internals PUBLIC moq::core
        Threads::Threads)
    target_compile_definitions(moq-service-test-internals
        PRIVATE ${_MOQ_SERVICE_FACADE_DEFS})
    target_link_libraries(moq-service-test-internals
        PUBLIC ${_MOQ_SERVICE_FACADE_LIBS})
    target_compile_features(moq-service-test-internals PUBLIC c_std_11)

    # Negotiated-profile substrate: the endpoint-offer/AUTO half of the
    # future-draft drift gate (the core half lives in tests/unit). It reuses
    # the SAME declared tables the core half uses -- one topology, two
    # authorities compared against it.
    add_executable(test_negotiated_profile_offer
        tests/test_negotiated_profile_offer.c
        ${PROJECT_SOURCE_DIR}/tests/support/np/np_tables.c
        ${PROJECT_SOURCE_DIR}/tests/support/np/np_oracle.c)
    target_link_libraries(test_negotiated_profile_offer PRIVATE
        moq-service-test-internals)
    target_compile_definitions(test_negotiated_profile_offer PRIVATE
        ${_MOQ_SERVICE_FACADE_DEFS})
    target_include_directories(test_negotiated_profile_offer PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${PROJECT_SOURCE_DIR}/tests/unit
        ${PROJECT_SOURCE_DIR}/tests/support/np)
    add_test(NAME negotiated_profile_offer
             COMMAND test_negotiated_profile_offer)

    add_executable(test_endpoint_resolve tests/test_endpoint_resolve.c)
    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(test_endpoint_resolve PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    target_link_libraries(test_endpoint_resolve PRIVATE
        moq-service-test-internals)
    # The test's compile-guarded cases (#ifdef MOQ_SERVICE_HAVE_*_MANAGED) must
    # see the same facade set the linked resolver was built with, or a built
    # backend takes the "not built" branch and mismatches.
    target_compile_definitions(test_endpoint_resolve PRIVATE
        ${_MOQ_SERVICE_FACADE_DEFS})
    target_include_directories(test_endpoint_resolve PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${PROJECT_SOURCE_DIR}/tests/unit)
    add_test(NAME endpoint_resolve COMMAND test_endpoint_resolve)

    add_executable(test_endpoint_tls_group_cfg tests/test_endpoint_tls_group_cfg.c)
    target_link_libraries(test_endpoint_tls_group_cfg PRIVATE moq-service-test-internals)
    target_compile_definitions(test_endpoint_tls_group_cfg PRIVATE ${_MOQ_SERVICE_FACADE_DEFS})
    target_include_directories(test_endpoint_tls_group_cfg PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(test_endpoint_tls_group_cfg PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME endpoint_tls_group_cfg COMMAND test_endpoint_tls_group_cfg)

    add_executable(test_endpoint_uri tests/test_endpoint_uri.c)
    target_link_libraries(test_endpoint_uri PRIVATE moq-service-test-internals)
    target_compile_definitions(test_endpoint_uri PRIVATE ${_MOQ_SERVICE_FACADE_DEFS})
    target_include_directories(test_endpoint_uri PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${PROJECT_SOURCE_DIR}/tests/unit)
    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(test_endpoint_uri PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME endpoint_uri COMMAND test_endpoint_uri)

    # This fixture includes endpoint.c with a typed managed-backend recorder in
    # place of a real transport provider; no service internals are linked.
    add_executable(test_endpoint_uri_effects
        tests/test_endpoint_uri_effects.c src/endpoint_uri.c)
    target_link_libraries(test_endpoint_uri_effects PRIVATE moq::core Threads::Threads)
    target_include_directories(test_endpoint_uri_effects PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${PROJECT_SOURCE_DIR}/adapters/proxygen/include)
    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
        target_compile_options(test_endpoint_uri_effects PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME endpoint_uri_effects COMMAND test_endpoint_uri_effects)

    # Handshake-bound propagation (picoquic only): prove the resolved value
    # reaches the QUIC context through the real connect path. endpoint.c is
    # recompiled with the picoquic setter renamed to a recorder the test
    # defines, so the seam exists only in this binary -- the shipping library
    # never sees it. Own object set for exactly that reason.
    if(MOQ_BUILD_PQ_THREADED OR MOQ_BUILD_PICO_WT_MANAGED)
        # Typed facade recorders exercise both header capabilities without
        # requiring the linked provider to implement preference selection.
        foreach(_cap IN ITEMS 0 1)
            set(_tls_test test_endpoint_tls_group_forwarding_${_cap})
            add_executable(${_tls_test}
                tests/test_endpoint_tls_group_forwarding.c src/endpoint_uri.c)
            target_link_libraries(${_tls_test} PRIVATE
                moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
            target_compile_definitions(${_tls_test} PRIVATE
                ${_MOQ_SERVICE_FACADE_DEFS} MOQ_TEST_TLS_PREFERENCE_AVAILABLE=${_cap})
            target_include_directories(${_tls_test} PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/include ${CMAKE_CURRENT_SOURCE_DIR}/src)
            target_compile_features(${_tls_test} PRIVATE c_std_11)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(${_tls_test} PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME endpoint_tls_group_forwarding_${_cap} COMMAND ${_tls_test})
        endforeach()

        # Real factories clean up before connect translates a synchronous
        # provider refusal back to the exact service result. No network starts.
        add_library(moq-service-tls-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-tls-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
        target_link_libraries(moq-service-tls-test-internals PUBLIC
            moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-tls-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            picoquic_set_key_exchange_preference=moq_test_refuse_group_preference)
        target_compile_features(moq-service-tls-test-internals PUBLIC c_std_11)
        add_executable(test_endpoint_tls_group_refusal tests/test_endpoint_tls_group_refusal.c)
        target_link_libraries(test_endpoint_tls_group_refusal PRIVATE
            moq-service-tls-test-internals)
        target_compile_definitions(test_endpoint_tls_group_refusal PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_tls_group_refusal PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            foreach(_target IN ITEMS moq-service-tls-test-internals test_endpoint_tls_group_refusal)
                target_compile_options(${_target} PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endforeach()
        endif()
        add_test(NAME endpoint_tls_group_refusal COMMAND test_endpoint_tls_group_refusal)

        add_library(moq-service-hs-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-hs-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-hs-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-hs-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            picoquic_set_default_handshake_timeout=moq_test_set_default_handshake_timeout)
        target_compile_features(moq-service-hs-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_handshake_timeout
            tests/test_endpoint_handshake_timeout.c)
        target_link_libraries(test_endpoint_handshake_timeout PRIVATE
            moq-service-hs-test-internals moq::core Threads::Threads)
        target_compile_definitions(test_endpoint_handshake_timeout PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_handshake_timeout PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_handshake_timeout
                 COMMAND test_endpoint_handshake_timeout)

        if(MOQ_ADAPTER_PICOQUIC_VERIFY_BACKEND STREQUAL "openssl")
            # Application certificate callback propagation through the real
            # endpoint create path. Private recorders observe verifier install
            # and select the existing eager raw-QUIC session for the lane
            # retirement test; shipping objects never see these renames.
            add_library(moq-service-cert-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
            target_include_directories(moq-service-cert-test-internals
                PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
                PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
            target_link_libraries(moq-service-cert-test-internals
                PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
            target_compile_definitions(moq-service-cert-test-internals PRIVATE
                ${_MOQ_SERVICE_FACADE_DEFS}
                moq_picoquic_set_cert_verify_callback=moq_test_set_cert_verify_callback
                moq_pq_threaded_create=moq_test_pq_threaded_create)
            target_compile_features(moq-service-cert-test-internals PUBLIC c_std_11)

            add_executable(test_endpoint_certificate_verify
                tests/test_endpoint_certificate_verify.c)
            target_link_libraries(test_endpoint_certificate_verify PRIVATE
                moq-service-cert-test-internals moq::core Threads::Threads)
            target_compile_options(test_endpoint_certificate_verify PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            target_compile_definitions(test_endpoint_certificate_verify PRIVATE
                ${_MOQ_SERVICE_FACADE_DEFS})
            target_include_directories(test_endpoint_certificate_verify PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/src
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME endpoint_certificate_verify
                     COMMAND test_endpoint_certificate_verify)
        endif()
    endif()

    # Service picoquic keepalive default (Vojtech idle-publisher report): prove
    # the endpoint's raw-threaded client carries keep_alive_interval_ms = 15000
    # into moq_pq_threaded_create(). endpoint.c is recompiled with the adapter
    # create renamed to a recorder the test defines, so the seam exists only in
    # this binary -- the shipping library never sees it. Own object set for
    # exactly that reason.
    if(MOQ_BUILD_PQ_THREADED)
        add_library(moq-service-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_pq_threaded_create=moq_test_pq_threaded_create)
        target_compile_features(moq-service-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_keepalive_default
            tests/test_endpoint_keepalive_default.c)
        target_link_libraries(test_endpoint_keepalive_default PRIVATE
            moq-service-ka-test-internals moq::core Threads::Threads
            ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(test_endpoint_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_keepalive_default
                 COMMAND test_endpoint_keepalive_default)

        add_executable(test_endpoint_socket_buffer_default
            tests/test_endpoint_socket_buffer_default.c)
        target_link_libraries(test_endpoint_socket_buffer_default PRIVATE
            moq-service-ka-test-internals moq::core Threads::Threads
            ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(test_endpoint_socket_buffer_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_socket_buffer_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_socket_buffer_default
                 COMMAND test_endpoint_socket_buffer_default)
    endif()

    if(MOQ_BUILD_PICO_WT_MANAGED)
        add_library(moq-service-pico-wt-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-pico-wt-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-pico-wt-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-pico-wt-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_pico_wt_managed_create=moq_test_pico_wt_managed_create)
        target_compile_features(moq-service-pico-wt-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_pico_wt_keepalive_default
            tests/test_endpoint_pico_wt_keepalive_default.c)
        target_link_libraries(test_endpoint_pico_wt_keepalive_default PRIVATE
            moq-service-pico-wt-ka-test-internals)
        target_compile_definitions(test_endpoint_pico_wt_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_pico_wt_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_pico_wt_keepalive_default
                 COMMAND test_endpoint_pico_wt_keepalive_default)

        add_executable(test_endpoint_wt_target tests/test_endpoint_wt_target.c)
        target_link_libraries(test_endpoint_wt_target PRIVATE
            moq-service-pico-wt-ka-test-internals)
        target_include_directories(test_endpoint_wt_target PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_wt_target COMMAND test_endpoint_wt_target)
    endif()

    if(MOQ_BUILD_MSQUIC_MANAGED)
        add_library(moq-service-msquic-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-msquic-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-msquic-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-msquic-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_msquic_managed_create=moq_test_msquic_managed_create)
        target_compile_features(moq-service-msquic-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_msquic_keepalive_default
            tests/test_endpoint_msquic_keepalive_default.c)
        target_link_libraries(test_endpoint_msquic_keepalive_default PRIVATE
            moq-service-msquic-ka-test-internals)
        target_compile_definitions(test_endpoint_msquic_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_msquic_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_msquic_keepalive_default
                 COMMAND test_endpoint_msquic_keepalive_default)
    endif()

    if(MOQ_BUILD_ADAPTER_MVFST)
        add_library(moq-service-mvfst-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-mvfst-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-mvfst-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-mvfst-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_mvfst_managed_create=moq_test_mvfst_managed_create)
        target_compile_features(moq-service-mvfst-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_mvfst_keepalive_default
            tests/test_endpoint_mvfst_keepalive_default.c)
        target_link_libraries(test_endpoint_mvfst_keepalive_default PRIVATE
            moq-service-mvfst-ka-test-internals)
        target_compile_definitions(test_endpoint_mvfst_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_mvfst_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_mvfst_keepalive_default
                 COMMAND test_endpoint_mvfst_keepalive_default)
    endif()

    if(MOQ_BUILD_ADAPTER_PROXYGEN)
        add_library(moq-service-proxygen-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-proxygen-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-proxygen-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-proxygen-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_proxygen_wt_managed_create=moq_test_proxygen_wt_managed_create)
        target_compile_features(moq-service-proxygen-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_proxygen_keepalive_default
            tests/test_endpoint_proxygen_keepalive_default.c)
        target_link_libraries(test_endpoint_proxygen_keepalive_default PRIVATE
            moq-service-proxygen-ka-test-internals)
        target_compile_definitions(test_endpoint_proxygen_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_proxygen_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_proxygen_keepalive_default
                 COMMAND test_endpoint_proxygen_keepalive_default)
    endif()

    if(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED)
        add_library(moq-service-wtquic-msquic-ka-test-internals OBJECT src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-wtquic-msquic-ka-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-wtquic-msquic-ka-test-internals
            PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_definitions(moq-service-wtquic-msquic-ka-test-internals PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS}
            moq_wtquic_msquic_managed_create=moq_test_wtquic_msquic_managed_create)
        target_compile_features(moq-service-wtquic-msquic-ka-test-internals PUBLIC c_std_11)

        add_executable(test_endpoint_wtquic_msquic_keepalive_default
            tests/test_endpoint_wtquic_msquic_keepalive_default.c)
        target_link_libraries(test_endpoint_wtquic_msquic_keepalive_default PRIVATE
            moq-service-wtquic-msquic-ka-test-internals)
        target_compile_definitions(test_endpoint_wtquic_msquic_keepalive_default PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_wtquic_msquic_keepalive_default PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME endpoint_wtquic_msquic_keepalive_default
                 COMMAND test_endpoint_wtquic_msquic_keepalive_default)
    endif()

    # White-box post() NULL-session contract test (no network, no msf): endpoint.c
    # with the bare-endpoint + pump seam so ep_pump_cycle can be driven with a
    # controlled session (NULL pre-establishment, then a live IDLE session). Own
    # object set so the testing define never leaks into the shipping library.
    # Direct production-TU fixtures link this endpoint-only support instead
    # of a second sender/receiver object; they also need the shared auth helper.
    add_library(moq-service-endpoint-test-internals OBJECT
        src/endpoint.c src/endpoint_uri.c src/media_auth.c)
    target_include_directories(moq-service-endpoint-test-internals
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    target_link_libraries(moq-service-endpoint-test-internals
        PUBLIC moq::core Threads::Threads ${_MOQ_SERVICE_FACADE_LIBS})
    target_compile_definitions(moq-service-endpoint-test-internals
        PRIVATE MOQ_MEDIA_SENDER_TESTING=1 ${_MOQ_SERVICE_FACADE_DEFS})
    target_compile_features(moq-service-endpoint-test-internals PUBLIC c_std_11)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(moq-service-endpoint-test-internals PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()

    add_executable(test_endpoint_post_contract tests/test_endpoint_post_contract.c)
    target_link_libraries(test_endpoint_post_contract PRIVATE
        moq-service-endpoint-test-internals)
    target_include_directories(test_endpoint_post_contract PRIVATE
        ${PROJECT_SOURCE_DIR}/tests/unit)
    add_test(NAME endpoint_post_contract COMMAND test_endpoint_post_contract)

    if(MOQ_BUILD_PQ_THREADED)
        add_executable(test_endpoint_pico_terminal tests/test_endpoint_pico_terminal.c)
        target_link_libraries(test_endpoint_pico_terminal PRIVATE
            moq-service-endpoint-test-internals)
        target_include_directories(test_endpoint_pico_terminal PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_endpoint_pico_terminal PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME endpoint_pico_terminal COMMAND test_endpoint_pico_terminal)
        set_tests_properties(endpoint_pico_terminal PROPERTIES TIMEOUT 30)
    endif()

    # moq_endpoint_drain succeeds only on a facade observation taken after the
    # hooks' owed output reached the session (a gated latched-facade stand-in).
    add_executable(test_endpoint_drain_barrier tests/test_endpoint_drain_barrier.c)
    target_link_libraries(test_endpoint_drain_barrier PRIVATE
        moq-service-endpoint-test-internals Threads::Threads)
    target_include_directories(test_endpoint_drain_barrier PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_endpoint_drain_barrier PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME endpoint_drain_barrier COMMAND test_endpoint_drain_barrier)
    set_tests_properties(endpoint_drain_barrier PROPERTIES TIMEOUT 120)

    # Concurrent moq_endpoint_stop runs one facade stop and refuses attach
    # (a gated facade stand-in holds the first stop inside its teardown).
    add_executable(test_endpoint_stop_concurrency
        tests/test_endpoint_stop_concurrency.c)
    target_link_libraries(test_endpoint_stop_concurrency PRIVATE
        moq-service-endpoint-test-internals Threads::Threads)
    target_include_directories(test_endpoint_stop_concurrency PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_endpoint_stop_concurrency PRIVATE -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME endpoint_stop_concurrency COMMAND test_endpoint_stop_concurrency)
    set_tests_properties(endpoint_stop_concurrency PROPERTIES TIMEOUT 60)

    add_executable(test_endpoint_negotiated_publication
        tests/test_endpoint_negotiated_publication.c)
    target_link_libraries(test_endpoint_negotiated_publication PRIVATE
        moq-service-endpoint-test-internals)
    target_include_directories(test_endpoint_negotiated_publication PRIVATE
        ${PROJECT_SOURCE_DIR}/tests/unit)
    add_test(NAME endpoint_negotiated_publication
             COMMAND test_endpoint_negotiated_publication)

    # The offer the picoquic family can carry, for raw QUIC and WebTransport.
    if(MOQ_BUILD_PQ_THREADED AND MOQ_BUILD_PICO_WT_MANAGED)
        add_executable(test_endpoint_backend_capability
            tests/test_endpoint_backend_capability.c)
        target_link_libraries(test_endpoint_backend_capability PRIVATE
            moq-service-endpoint-test-internals)
        target_include_directories(test_endpoint_backend_capability PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
        target_compile_definitions(test_endpoint_backend_capability PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        add_test(NAME endpoint_backend_capability
                 COMMAND test_endpoint_backend_capability)
    endif()

    # White-box catalog-update test: compile the receiver (+ endpoint) with the
    # test seam so the catalog ingest/reconcile path can be driven with crafted
    # objects, no network. Built as its own object set (the testing define would
    # otherwise leak into the shipping receiver).
    if(TARGET moq::msf)
        add_executable(test_media_receiver_init tests/test_media_receiver_init.c)
        target_link_libraries(test_media_receiver_init PRIVATE moq::service)
        target_include_directories(test_media_receiver_init PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_media_receiver_init PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME media_receiver_init COMMAND test_media_receiver_init)
        set_tests_properties(media_receiver_init PROPERTIES TIMEOUT 30)

        add_library(moq-service-receiver-test-internals OBJECT
            src/media_receiver.c src/media_receiver_order.c src/media_auth.c
            src/endpoint.c src/endpoint_uri.c ${_MOQ_SERVICE_LM_SOURCES})
        target_include_directories(moq-service-receiver-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-receiver-test-internals
            PUBLIC moq::core moq::msf Threads::Threads ${_MOQ_SERVICE_TS_LIBS}
                   ${_MOQ_SERVICE_LM_LIBS})
        target_compile_definitions(moq-service-receiver-test-internals
            PRIVATE ${_MOQ_SERVICE_TS_DEFS} ${_MOQ_SERVICE_LM_DEFS}
                    MOQ_MEDIA_RECEIVER_TESTING=1 ${_MOQ_SERVICE_FACADE_DEFS})
        target_link_libraries(moq-service-receiver-test-internals
            PUBLIC ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_features(moq-service-receiver-test-internals
            PUBLIC c_std_11)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(moq-service-receiver-test-internals PRIVATE -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()

        add_executable(test_media_catalog_update
            tests/test_media_catalog_update.c)
        target_link_libraries(test_media_catalog_update PRIVATE
            moq-service-receiver-test-internals)
        target_include_directories(test_media_catalog_update PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_catalog_update COMMAND test_media_catalog_update)

        add_executable(test_media_receiver_msf02
            tests/test_media_receiver_msf02.c)
        target_link_libraries(test_media_receiver_msf02 PRIVATE
            moq-service-receiver-test-internals)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_media_receiver_msf02 PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME media_receiver_msf02 COMMAND test_media_receiver_msf02)
        set_tests_properties(media_receiver_msf02 PROPERTIES TIMEOUT 120)

        # The media player over a real publisher, with the receiver on a
        # bare test endpoint (the receiver test seams).
        if(TARGET moq::playback AND TARGET moq::sim AND TARGET moq::loc)
            add_executable(test_media_player
                tests/test_media_player.c src/media_player.c)
            # The engine's own seams too, where its test build exists.
            if(TARGET moq-playback-test-internals)
                set(_moq_player_engine moq-playback-test-internals)
            else()
                set(_moq_player_engine moq::playback)
            endif()
            target_link_libraries(test_media_player PRIVATE
                moq-service-receiver-test-internals ${_moq_player_engine} moq::sim moq::loc)
            target_compile_definitions(test_media_player PRIVATE MOQ_MEDIA_PLAYER_TESTING=1)
            target_include_directories(test_media_player PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_player PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_player COMMAND test_media_player)
            set_tests_properties(media_player PROPERTIES TIMEOUT 120)
        endif()
        if(TARGET moq::playback)
            add_executable(test_media_player_abi tests/test_media_player_abi.c)
            target_link_libraries(test_media_player_abi PRIVATE moq::service)
            add_test(NAME media_player_abi COMMAND test_media_player_abi)
            add_executable(test_media_player_abi_short_enums tests/test_media_player_abi.c)
            target_link_libraries(test_media_player_abi_short_enums PRIVATE moq::service)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_player_abi PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                target_compile_options(test_media_player_abi_short_enums PRIVATE
                    -fshort-enums -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_player_abi_short_enums COMMAND test_media_player_abi_short_enums)
            add_test(NAME media_player_symbols COMMAND ${CMAKE_COMMAND}
                -DNM=${CMAKE_NM} -DREADELF=${CMAKE_READELF}
                -DELF=$<STREQUAL:${CMAKE_EXECUTABLE_FORMAT},ELF>
                -DLIBRARY=$<TARGET_FILE:moq-service>
                -DSHARED=$<BOOL:${BUILD_SHARED_LIBS}>
                -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_player_symbols.cmake)
            set_tests_properties(media_player_symbols PROPERTIES TIMEOUT 60)
        endif()

        # Publication-race test (MOQ-MEDIA-CP-LOOKUP-RACE): deterministic
        # try-lock phase oracle for the effective-catalog publication vs the
        # public content-protection lookup, plus a TSan stress companion.
        add_executable(test_media_catalog_publication_race
            tests/test_media_catalog_publication_race.c)
        target_link_libraries(test_media_catalog_publication_race PRIVATE
            moq-service-receiver-test-internals)
        target_include_directories(test_media_catalog_publication_race PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_catalog_publication_race
            COMMAND test_media_catalog_publication_race)

        # Checked construction arithmetic: ledger allocator, real result and
        # the public pre-attachment boundary. Deterministic; no timing races.
        add_executable(test_media_receiver_construct_arith
            tests/test_media_receiver_construct_arith.c)
        target_link_libraries(test_media_receiver_construct_arith PRIVATE
            moq-service-receiver-test-internals)
        target_include_directories(test_media_receiver_construct_arith PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_receiver_construct_arith
            COMMAND test_media_receiver_construct_arith)
        # API/export contract for the description copy operation: typed
        # declaration + floor by the configured compiler, exact symbol by nm.
        set(_moq_desc_copy_api_includes
            ${CMAKE_CURRENT_SOURCE_DIR}/include
            ${PROJECT_SOURCE_DIR}/core/include
            ${PROJECT_SOURCE_DIR}/media/msf/include
            ${PROJECT_SOURCE_DIR}/media/object/include
            ${PROJECT_SOURCE_DIR}/media/loc/include
            ${PROJECT_SOURCE_DIR}/media/cmaf/include)
        add_test(NAME media_receiver_desc_copy_api
            COMMAND ${CMAKE_COMMAND}
                -DHEADER=${CMAKE_CURRENT_SOURCE_DIR}/include/moq/media_receiver.h
                -DLIB=$<TARGET_FILE:moq-service>
                -DNM=${CMAKE_NM}
                -DCC=${CMAKE_C_COMPILER}
                "-DINCLUDES=${_moq_desc_copy_api_includes}"
                -DWORK=${CMAKE_CURRENT_BINARY_DIR}/desc_copy_api
                -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_desc_copy_api.cmake)
        # The gate's own controls: scratch headers/archives and wrapped tools
        # must each be reported as the named fact (must PASS).
        add_test(NAME media_receiver_desc_copy_api_controls
            COMMAND ${CMAKE_COMMAND}
                -DSCRIPT=${CMAKE_CURRENT_SOURCE_DIR}/tests/check_desc_copy_api.cmake
                -DHEADER=${CMAKE_CURRENT_SOURCE_DIR}/include/moq/media_receiver.h
                -DLIB=$<TARGET_FILE:moq-service>
                -DCC=${CMAKE_C_COMPILER}
                -DAR=${CMAKE_AR}
                -DNM=${CMAKE_NM}
                "-DINCLUDES=${_moq_desc_copy_api_includes}"
                -DWORK=${CMAKE_CURRENT_BINARY_DIR}/desc_copy_api_controls
                -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_desc_copy_api_controls.cmake)

        # Scripted-peer facade test (no network): drive the REAL
        # receiver_hook with a simpair client session and inject crafted moqx
        # control + subgroup data bytes. Requires moq-sim.
        if(TARGET moq::sim)
            add_executable(test_media_receiver_auth tests/test_media_receiver_auth.c)
            target_link_libraries(test_media_receiver_auth PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_auth PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_receiver_auth PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_receiver_auth COMMAND test_media_receiver_auth)
            set_tests_properties(media_receiver_auth PROPERTIES TIMEOUT 30)

            # This fixture includes the production receiver conversion, so link
            # endpoint-only support rather than a second receiver object.
            add_executable(test_media_receiver_companion
                tests/test_media_receiver_companion.c
                src/media_receiver_order.c
                tests/receiver_legacy_ts_caller.c)
            target_link_libraries(test_media_receiver_companion PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_companion PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_companion PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_companion
                COMMAND test_media_receiver_companion)
            set_tests_properties(media_receiver_companion PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_track_options
                tests/test_media_receiver_track_options.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_track_options PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_track_options PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_track_options PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_track_options
                COMMAND test_media_receiver_track_options)
            set_tests_properties(media_receiver_track_options PROPERTIES TIMEOUT 30)

            # Standalone FETCH of a media track: created/terminal events, the
            # FETCH origin, cancel, withdraw, the per-track bound and session
            # close, over a simulated pair on drafts 16, 18 and 22.
            add_executable(test_media_receiver_fetch
                tests/test_media_receiver_fetch.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_fetch PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_fetch PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_fetch PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_fetch
                COMMAND test_media_receiver_fetch)
            set_tests_properties(media_receiver_fetch PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_ack_failure
                tests/test_media_receiver_ack_failure.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_ack_failure PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_ack_failure PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_ack_failure PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_ack_failure
                COMMAND test_media_receiver_ack_failure)
            set_tests_properties(media_receiver_ack_failure PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_delivery_failure
                tests/test_media_receiver_delivery_failure.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_delivery_failure PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_delivery_failure PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_delivery_failure PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_delivery_failure
                COMMAND test_media_receiver_delivery_failure)
            set_tests_properties(media_receiver_delivery_failure PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_update_failure
                tests/test_media_receiver_update_failure.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_update_failure PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_update_failure PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_update_failure PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_update_failure
                COMMAND test_media_receiver_update_failure)
            set_tests_properties(media_receiver_update_failure PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_metadata_copy
                tests/test_media_receiver_metadata_copy.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_metadata_copy PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_metadata_copy PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_metadata_copy PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_metadata_copy
                COMMAND test_media_receiver_metadata_copy)
            set_tests_properties(media_receiver_metadata_copy PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_loc05
                tests/test_media_receiver_loc05.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_loc05 PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_loc05 PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_loc05 PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_loc05
                COMMAND test_media_receiver_loc05)
            set_tests_properties(media_receiver_loc05 PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_origin
                tests/test_media_receiver_origin.c
                tests/receiver_legacy_ts_caller.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_origin PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_origin PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_origin PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_origin COMMAND test_media_receiver_origin)
            set_tests_properties(media_receiver_origin PROPERTIES TIMEOUT 30)

            # Fill loss on the stream-terminal lane, draft 22.
            add_executable(test_media_receiver_fill_lane
                tests/test_media_receiver_fill_lane.c
                tests/receiver_legacy_ts_caller.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_fill_lane PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_fill_lane PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_fill_lane PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_fill_lane COMMAND test_media_receiver_fill_lane)
            set_tests_properties(media_receiver_fill_lane PROPERTIES TIMEOUT 30)

            # Retirement and reorder-window ownership through the real hook.
            add_executable(test_media_receiver_lane_hook
                tests/test_media_receiver_lane_hook.c
                tests/receiver_legacy_ts_caller.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_lane_hook PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_lane_hook PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(TARGET moq::mpeg2ts)
                target_link_libraries(test_media_receiver_lane_hook PRIVATE moq::mpeg2ts)
                target_include_directories(test_media_receiver_lane_hook PRIVATE
                    ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
                target_compile_definitions(test_media_receiver_lane_hook PRIVATE
                    ${_MOQ_SERVICE_TS_DEFS} MOQ_TEST_HAVE_TS=1)
            endif()
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_lane_hook PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_lane_hook COMMAND test_media_receiver_lane_hook)
            set_tests_properties(media_receiver_lane_hook PROPERTIES TIMEOUT 30)

            add_executable(test_media_receiver_fill_control
                tests/test_media_receiver_fill_control.c
                tests/receiver_legacy_ts_caller.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_fill_control PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_fill_control PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_fill_control PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_fill_control COMMAND test_media_receiver_fill_control)
            set_tests_properties(media_receiver_fill_control PROPERTIES TIMEOUT 30)

            # LOCMAF tracks: live decoding, Group slots and their accounting,
            # and the fill hand-off (white-box).
            if(TARGET moq::locmaf)
                foreach(_lm_test media_receiver_locmaf media_receiver_locmaf_fill)
                    add_executable(test_${_lm_test}
                        tests/test_${_lm_test}.c
                        ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c
                        src/media_receiver_order.c ${_MOQ_SERVICE_LM_SOURCES})
                    target_link_libraries(test_${_lm_test} PRIVATE
                        moq-service-endpoint-test-internals moq::msf moq::loc
                        ${_MOQ_SERVICE_TS_LIBS} ${_MOQ_SERVICE_LM_LIBS})
                    target_include_directories(test_${_lm_test} PRIVATE
                        ${PROJECT_SOURCE_DIR}/tests/unit
                        ${PROJECT_SOURCE_DIR}/tests/support)
                    target_compile_definitions(test_${_lm_test} PRIVATE
                        ${_MOQ_SERVICE_TS_DEFS} ${_MOQ_SERVICE_LM_DEFS})
                    if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                        target_compile_options(test_${_lm_test} PRIVATE
                            -Wall -Wextra -Wpedantic
                            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                    endif()
                    add_test(NAME ${_lm_test} COMMAND test_${_lm_test})
                    set_tests_properties(${_lm_test} PROPERTIES TIMEOUT 60
                        LABELS "service;locmaf")
                endforeach()
            endif()

            # Fills of an MPEG2TS track: per-fill delivery domains, the
            # terminal after the fill's Objects and its loss summary.
            if(TARGET moq::mpeg2ts)
                add_executable(test_media_receiver_ts_fill
                    tests/test_media_receiver_ts_fill.c
                    src/media_receiver_order.c)
                target_link_libraries(test_media_receiver_ts_fill PRIVATE
                    moq-service-endpoint-test-internals moq::msf moq::mpeg2ts)
                target_include_directories(test_media_receiver_ts_fill PRIVATE
                    ${PROJECT_SOURCE_DIR}/tests/unit
                    ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
                target_compile_definitions(test_media_receiver_ts_fill PRIVATE
                    ${_MOQ_SERVICE_TS_DEFS})
                if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                    target_compile_options(test_media_receiver_ts_fill PRIVATE
                        -Wall -Wextra -Wpedantic
                        $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                endif()
                add_test(NAME media_receiver_ts_fill COMMAND test_media_receiver_ts_fill)
                set_tests_properties(media_receiver_ts_fill PROPERTIES TIMEOUT 30)

                # Standalone fetches of an MPEG2TS track: origin, intact
                # payloads, the live reorder window bypassed, the terminal
                # after the Objects and the peer-gap loss summary.
                add_executable(test_media_receiver_ts_fetch
                    tests/test_media_receiver_ts_fetch.c
                    src/media_receiver_order.c)
                target_link_libraries(test_media_receiver_ts_fetch PRIVATE
                    moq-service-endpoint-test-internals moq::msf moq::mpeg2ts)
                target_include_directories(test_media_receiver_ts_fetch PRIVATE
                    ${PROJECT_SOURCE_DIR}/tests/unit
                    ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
                target_compile_definitions(test_media_receiver_ts_fetch PRIVATE
                    ${_MOQ_SERVICE_TS_DEFS})
                if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                    target_compile_options(test_media_receiver_ts_fetch PRIVATE
                        -Wall -Wextra -Wpedantic
                        $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                endif()
                add_test(NAME media_receiver_ts_fetch COMMAND test_media_receiver_ts_fetch)
                set_tests_properties(media_receiver_ts_fetch PROPERTIES TIMEOUT 30)

                # The stream-terminal lane behind an MPEG2TS reorder window.
                add_executable(test_media_receiver_ts_lane
                    tests/test_media_receiver_ts_lane.c
                    src/media_receiver_order.c)
                target_link_libraries(test_media_receiver_ts_lane PRIVATE
                    moq-service-endpoint-test-internals moq::msf moq::mpeg2ts)
                target_include_directories(test_media_receiver_ts_lane PRIVATE
                    ${PROJECT_SOURCE_DIR}/tests/unit
                    ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
                target_compile_definitions(test_media_receiver_ts_lane PRIVATE
                    ${_MOQ_SERVICE_TS_DEFS})
                if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                    target_compile_options(test_media_receiver_ts_lane PRIVATE
                        -Wall -Wextra -Wpedantic
                        $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                endif()
                add_test(NAME media_receiver_ts_lane COMMAND test_media_receiver_ts_lane)
                set_tests_properties(media_receiver_ts_lane PROPERTIES TIMEOUT 30)
            endif()

            add_executable(test_media_catalog_bootstrap
                tests/test_media_catalog_bootstrap.c)
            target_link_libraries(test_media_catalog_bootstrap PRIVATE
                moq-service-receiver-test-internals moq::msf moq::sim)
            target_include_directories(test_media_catalog_bootstrap PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_catalog_bootstrap PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_catalog_bootstrap COMMAND test_media_catalog_bootstrap)
            set_tests_properties(media_catalog_bootstrap PROPERTIES TIMEOUT 30)

            # Description copy contract: writer/reader lock phase oracle,
            # functional oracle over the public function, and a production
            # description through the real pump hook with a scripted peer.
            add_executable(test_media_receiver_desc_copy
                tests/test_media_receiver_desc_copy.c)
            target_link_libraries(test_media_receiver_desc_copy PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_desc_copy PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_desc_copy
                COMMAND test_media_receiver_desc_copy)
            # Decoder observations: common spans, the coallocated CMAF
            # record, its allocations and lifetime.
            add_executable(test_media_receiver_cmaf_record
                tests/test_media_receiver_cmaf_record.c
                ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
            target_link_libraries(test_media_receiver_cmaf_record PRIVATE
                moq-service-receiver-test-internals)
            target_include_directories(test_media_receiver_cmaf_record PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/tests/support
                ${CMAKE_CURRENT_SOURCE_DIR}/tests)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_cmaf_record PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_cmaf_record
                COMMAND test_media_receiver_cmaf_record)
            set_tests_properties(media_receiver_cmaf_record PROPERTIES TIMEOUT 60)
            add_executable(test_media_receiver_scripted
                tests/test_media_receiver_scripted.c)
            target_link_libraries(test_media_receiver_scripted PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_scripted PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_scripted PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_scripted
                COMMAND test_media_receiver_scripted)
            set_tests_properties(media_receiver_scripted PROPERTIES TIMEOUT 30)
            add_executable(test_media_receiver_malformed
                tests/test_media_receiver_malformed.c)
            target_link_libraries(test_media_receiver_malformed PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_malformed PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_malformed
                COMMAND test_media_receiver_malformed)
            add_executable(test_service_goaway_dispatch_receiver
                tests/test_service_goaway_dispatch.c)
            target_link_libraries(test_service_goaway_dispatch_receiver PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_compile_definitions(test_service_goaway_dispatch_receiver PRIVATE
                SERVICE_GOAWAY_RECEIVER=1)
            target_include_directories(test_service_goaway_dispatch_receiver PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME service_goaway_dispatch_receiver
                COMMAND test_service_goaway_dispatch_receiver)
            add_executable(test_media_receiver_wire_identity
                tests/test_media_receiver_wire_identity.c)
            target_link_libraries(test_media_receiver_wire_identity PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_wire_identity PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_wire_identity
                COMMAND test_media_receiver_wire_identity)
            add_executable(test_media_receiver_update_ack
                tests/test_media_receiver_update_ack.c)
            target_link_libraries(test_media_receiver_update_ack PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_update_ack PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_update_ack
                COMMAND test_media_receiver_update_ack)

            # Large-object intake guard: a single large LOC video object
            # (64/128/256 KiB, plus a type-0x31 extension-enabled variant) fed
            # in wire chunks must surface via poll_object byte-exact through the
            # real media_receiver, covering the session -> subscriber ->
            # media_receiver intake path for large payloads.
            add_executable(test_media_receiver_largeobj
                tests/test_media_receiver_largeobj.c)
            target_link_libraries(test_media_receiver_largeobj PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_largeobj PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_largeobj
                COMMAND test_media_receiver_largeobj)

            # Retained-buffer handoff: a buffer the receiver keeps crosses as
            # is only when the move is provably exclusive, else as a copy made
            # after admission; the second run overlaps application release
            # with production.
            add_executable(test_media_receiver_payload_handoff
                tests/test_media_receiver_payload_handoff.c)
            target_link_libraries(test_media_receiver_payload_handoff PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_payload_handoff PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
            if(TARGET moq::mpeg2ts)
                target_compile_definitions(test_media_receiver_payload_handoff PRIVATE
                    MOQ_TEST_HAVE_MPEG2TS)
            endif()
            add_test(NAME media_receiver_payload_handoff
                COMMAND test_media_receiver_payload_handoff)
            add_test(NAME media_receiver_payload_handoff_concurrent
                COMMAND test_media_receiver_payload_handoff --concurrent)
            set_tests_properties(media_receiver_payload_handoff
                media_receiver_payload_handoff_concurrent PROPERTIES TIMEOUT 60)

            # The subscriber's queued payloads are released on the network
            # thread when the receiver is destroyed elsewhere, also when every
            # allocation destroy could make is refused (white-box).
            add_executable(test_media_receiver_facade_teardown
                tests/test_media_receiver_facade_teardown.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_facade_teardown PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::sim)
            target_include_directories(test_media_receiver_facade_teardown PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_facade_teardown PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_facade_teardown
                COMMAND test_media_receiver_facade_teardown)
            set_tests_properties(media_receiver_facade_teardown PROPERTIES TIMEOUT 60)

            # Reported times do not depend on whether a queued object's
            # buffers were copied; a parked TS status keeps its own copy of
            # shared properties (white-box).
            add_executable(test_media_receiver_epoch_handoff
                tests/test_media_receiver_epoch_handoff.c
                src/media_receiver_order.c)
            target_link_libraries(test_media_receiver_epoch_handoff PRIVATE
                moq-service-endpoint-test-internals moq::msf moq::loc ${_MOQ_SERVICE_TS_LIBS})
            target_include_directories(test_media_receiver_epoch_handoff PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
            target_compile_definitions(test_media_receiver_epoch_handoff PRIVATE
                ${_MOQ_SERVICE_TS_DEFS})
            if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_media_receiver_epoch_handoff PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_receiver_epoch_handoff
                COMMAND test_media_receiver_epoch_handoff)
            set_tests_properties(media_receiver_epoch_handoff PROPERTIES TIMEOUT 60)

            # Regression: catalog delivered via a FETCH object
            # stream (object arrives before FETCH_OK).
            add_executable(test_media_receiver_fetch_catalog
                tests/test_media_receiver_fetch_catalog.c)
            target_link_libraries(test_media_receiver_fetch_catalog PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_fetch_catalog PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_fetch_catalog
                COMMAND test_media_receiver_fetch_catalog)

            # Catalog FETCH data stream RESET by the peer: the RESET terminal
            # clears the receiver's catalog-fetch correlation handle.
            add_executable(test_media_receiver_fetch_catalog_reset
                tests/test_media_receiver_fetch_catalog_reset.c)
            target_link_libraries(test_media_receiver_fetch_catalog_reset PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_fetch_catalog_reset PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_fetch_catalog_reset
                COMMAND test_media_receiver_fetch_catalog_reset)

            # Catalog Joining FETCH rejected NOT_SUPPORTED with no catalog ever
            # delivered: not fatal, correlation handle cleared, and no track
            # discovery -- the relay-side bootstrap gap as the receiver sees it.
            add_executable(test_media_receiver_fetch_catalog_rejected
                tests/test_media_receiver_fetch_catalog_rejected.c)
            target_link_libraries(test_media_receiver_fetch_catalog_rejected PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_fetch_catalog_rejected PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_fetch_catalog_rejected
                COMMAND test_media_receiver_fetch_catalog_rejected)

            # Roleless MSF catalog classified by codec.
            add_executable(test_media_receiver_roleless
                tests/test_media_receiver_roleless.c)
            target_link_libraries(test_media_receiver_roleless PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_roleless PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_roleless
                COMMAND test_media_receiver_roleless)

            # Receiver destroy cancels live subscriptions: drive the real hook to
            # ACTIVE catalog + media subscriptions, run the production teardown
            # path, and assert UNSUBSCRIBE is emitted for each (not just a local
            # facade destroy that leaves session subscriptions active).
            add_executable(test_media_receiver_teardown
                tests/test_media_receiver_teardown.c)
            target_link_libraries(test_media_receiver_teardown PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_teardown PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_teardown
                COMMAND test_media_receiver_teardown)

            # Teardown RESUMES under transient session-queue backpressure: the
            # cancel task returns WOULD_BLOCK and the pump requeues the same node.
            add_executable(test_media_receiver_teardown_retry
                tests/test_media_receiver_teardown_retry.c)
            target_link_libraries(test_media_receiver_teardown_retry PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_media_receiver_teardown_retry PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_receiver_teardown_retry
                COMMAND test_media_receiver_teardown_retry)

            # What an end is given before a close: a drain's settle time, and
            # the last pump cycle a reader waits for.
            add_executable(test_endpoint_end_settle tests/test_endpoint_end_settle.c)
            target_link_libraries(test_endpoint_end_settle PRIVATE
                moq-service-receiver-test-internals moq::sim)
            target_include_directories(test_endpoint_end_settle PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/src ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_endpoint_end_settle PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME endpoint_end_settle COMMAND test_endpoint_end_settle)
            set_tests_properties(endpoint_end_settle PROPERTIES TIMEOUT 60)
        endif()

        # White-box sender catalog-content test (no network): build the catalog
        # the sender would publish after add/remove, to pin coalescing and the
        # no-op dedup deterministically.
        add_library(moq-service-sender-test-internals OBJECT
            ${MOQ_MEDIA_SENDER_TEST_SOURCES} src/media_auth.c src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-sender-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-sender-test-internals
            PUBLIC moq::core moq::msf Threads::Threads ${_MOQ_SERVICE_TS_LIBS}
                   ${_MOQ_SERVICE_LM_LIBS})
        target_compile_definitions(moq-service-sender-test-internals
            PRIVATE ${_MOQ_SERVICE_TS_DEFS} ${_MOQ_SERVICE_LM_DEFS}
                    MOQ_MEDIA_SENDER_TESTING=1 ${_MOQ_SERVICE_FACADE_DEFS})
        target_link_libraries(moq-service-sender-test-internals
            PUBLIC ${_MOQ_SERVICE_FACADE_LIBS})
        target_compile_features(moq-service-sender-test-internals
            PUBLIC c_std_11)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(moq-service-sender-test-internals PRIVATE -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()

        add_executable(test_media_sender_catalog
            tests/test_media_sender_catalog.c)
        target_link_libraries(test_media_sender_catalog PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_catalog PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_sender_catalog COMMAND test_media_sender_catalog)

        add_executable(test_media_track_cfg_init tests/test_media_track_cfg_init.c)
        target_link_libraries(test_media_track_cfg_init PRIVATE moq::service)
        target_compile_options(test_media_track_cfg_init PRIVATE
            $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
        add_test(NAME media_track_cfg_init COMMAND test_media_track_cfg_init)

        if(TARGET moq::sim)
            add_executable(test_media_sender_auth tests/test_media_sender_auth.c)
            target_link_libraries(test_media_sender_auth PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_auth PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_auth PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_auth COMMAND test_media_sender_auth)
            set_tests_properties(media_sender_auth PROPERTIES TIMEOUT 30)

            add_executable(test_media_sender_startup tests/test_media_sender_startup.c)
            target_link_libraries(test_media_sender_startup PRIVATE moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_startup PRIVATE ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_startup PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_startup COMMAND test_media_sender_startup)
            set_tests_properties(media_sender_startup PROPERTIES TIMEOUT 30)

            add_executable(test_media_sender_priority
                tests/test_media_sender_priority.c)
            target_link_libraries(test_media_sender_priority PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_priority PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_priority PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_priority COMMAND test_media_sender_priority)

            # What a sender owes a graceful drain after each pump.
            add_executable(test_media_sender_owed_output
                tests/test_media_sender_owed_output.c)
            target_link_libraries(test_media_sender_owed_output PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_owed_output PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_owed_output PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_owed_output COMMAND test_media_sender_owed_output)

            # Application event timelines: Group numbering, a full queue,
            # what an event track refuses, and the sender's two stops.
            add_executable(test_media_sender_event_track
                tests/test_media_sender_event_track.c)
            target_link_libraries(test_media_sender_event_track PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_event_track PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_event_track PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_event_track COMMAND test_media_sender_event_track)
            add_executable(test_media_sender_subgroup_terminal
                tests/test_media_sender_subgroup_terminal.c)
            target_link_libraries(test_media_sender_subgroup_terminal PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_subgroup_terminal PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            target_compile_options(test_media_sender_subgroup_terminal PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_subgroup_terminal
                COMMAND test_media_sender_subgroup_terminal)
            set_tests_properties(media_sender_subgroup_terminal PROPERTIES TIMEOUT 30)
        endif()

        add_executable(test_service_surfaces tests/test_service_surfaces.c)
        target_link_libraries(test_service_surfaces PRIVATE
            moq-service-sender-test-internals)
        target_compile_definitions(test_service_surfaces PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_service_surfaces PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/src
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME service_surfaces COMMAND test_service_surfaces)

        if(TARGET moq::sim)
            add_executable(test_service_goaway_dispatch_sender
                tests/test_service_goaway_dispatch.c)
            target_link_libraries(test_service_goaway_dispatch_sender PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_service_goaway_dispatch_sender PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME service_goaway_dispatch_sender
                COMMAND test_service_goaway_dispatch_sender)

            add_executable(test_sender_companion tests/test_sender_companion.c)
            target_link_libraries(test_sender_companion PRIVATE
                moq-service-sender-test-internals moq::sim)
            add_test(NAME sender_companion COMMAND test_sender_companion)

            add_executable(test_media_sender_namespace_terminated
                tests/test_media_sender_namespace_terminated.c)
            target_link_libraries(test_media_sender_namespace_terminated PRIVATE
                moq-service-sender-test-internals moq::sim Threads::Threads)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_sender_namespace_terminated PRIVATE
                    -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_sender_namespace_terminated
                COMMAND test_media_sender_namespace_terminated)
            set_tests_properties(media_sender_namespace_terminated PROPERTIES TIMEOUT 30)
        endif()

        # MSF 5.1.2 generatedAt must not decide no-op dedup. Deterministic:
        # the catalog clock is pinned through the sender's instance-owned test
        # seam, so nothing here waits on a millisecond boundary. The refresh
        # case drives a real SimPair subscriber, so this target links moq::sim
        # directly and is registered only when that target exists.
        if(TARGET moq::sim)
            add_executable(test_media_sender_catalog_generatedat
                tests/test_media_sender_catalog_generatedat.c)
            # moq::core and moq::msf arrive through the test-internals target's
            # PUBLIC interface; naming them again would put a second copy of
            # each archive on the link line, which ld64 reports as a duplicate.
            target_link_libraries(test_media_sender_catalog_generatedat PRIVATE
                moq-service-sender-test-internals moq::sim Threads::Threads)
            target_include_directories(test_media_sender_catalog_generatedat
                PRIVATE ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_catalog_generatedat
                COMMAND test_media_sender_catalog_generatedat)

            # The catalog revision a sender publishes (MSF-01 by default,
            # MSF-02 on request). The SAP-key case drives a real SimPair
            # subscriber, so this target links moq::sim directly.
            add_executable(test_media_sender_msf02
                tests/test_media_sender_msf02.c)
            target_link_libraries(test_media_sender_msf02 PRIVATE
                moq-service-sender-test-internals moq::sim Threads::Threads)
            target_include_directories(test_media_sender_msf02
                PRIVATE ${PROJECT_SOURCE_DIR}/tests/unit)
            if(TARGET moq::mpeg2ts)
                target_compile_definitions(test_media_sender_msf02 PRIVATE
                    MOQ_TEST_HAVE_MPEG2TS)
            endif()
            target_compile_options(test_media_sender_msf02 PRIVATE
                $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall;-Wextra;-Wpedantic;-Werror>)
            add_test(NAME media_sender_msf02 COMMAND test_media_sender_msf02)
            set_tests_properties(media_sender_msf02 PROPERTIES TIMEOUT 60)
        endif()

        # Lifecycle callbacks (on_ready / on_closed): deterministic, no network.
        # Drives the production fire helpers via the same test seam.
        add_executable(test_media_sender_lifecycle
            tests/test_media_sender_lifecycle.c)
        target_link_libraries(test_media_sender_lifecycle PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_lifecycle PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_sender_lifecycle
            COMMAND test_media_sender_lifecycle)
        # Checked construction arithmetic: ledger allocator, real result and
        # the public pre-attachment boundary. Deterministic; no timing races.
        add_executable(test_media_sender_construct_arith
            tests/test_media_sender_construct_arith.c)
        target_link_libraries(test_media_sender_construct_arith PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_construct_arith PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        target_compile_options(test_media_sender_construct_arith PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_construct_arith
            COMMAND test_media_sender_construct_arith)
        set_tests_properties(media_sender_construct_arith PROPERTIES TIMEOUT 30)
        # CMSF §3.4 group-start rule on every Object that opens a group,
        # explicit or implicit: pre-ready writes on a sender without an
        # endpoint; no network.
        add_executable(test_media_sender_group_start
            tests/test_media_sender_group_start.c
            ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
        target_link_libraries(test_media_sender_group_start PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_group_start PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit ${PROJECT_SOURCE_DIR}/tests/support)
        target_compile_options(test_media_sender_group_start PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_group_start COMMAND test_media_sender_group_start)
        set_tests_properties(media_sender_group_start PROPERTIES TIMEOUT 30)
        # Terminal-endpoint mutator refusals and BLOCK_TIMEOUT deadline
        # boundaries on a bare endpoint; no network.
        add_executable(test_media_sender_terminal_boundary
            tests/test_media_sender_terminal_boundary.c)
        target_link_libraries(test_media_sender_terminal_boundary PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_terminal_boundary PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        target_compile_options(test_media_sender_terminal_boundary PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_terminal_boundary
            COMMAND test_media_sender_terminal_boundary)
        set_tests_properties(media_sender_terminal_boundary PROPERTIES TIMEOUT 30)
        add_test(NAME media_sender_terminal_boundary_controls
            COMMAND test_media_sender_terminal_boundary --controls)
        set_tests_properties(media_sender_terminal_boundary_controls PROPERTIES TIMEOUT 30)
        # Checked add_track arithmetic: span aggregate, ref-id count product,
        # generated-name addition; ledger allocator and pre-traversal witness.
        add_executable(test_media_sender_track_arith
            tests/test_media_sender_track_arith.c)
        target_link_libraries(test_media_sender_track_arith PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_track_arith PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        target_compile_options(test_media_sender_track_arith PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_track_arith COMMAND test_media_sender_track_arith)
        set_tests_properties(media_sender_track_arith PROPERTIES TIMEOUT 30)
        # BLOCK_TIMEOUT deadline arithmetic and error handling: scripted
        # clock/wait rail over the real public write path.
        add_executable(test_media_sender_deadline tests/test_media_sender_deadline.c)
        target_link_libraries(test_media_sender_deadline PRIVATE
            moq-service-sender-test-internals)
        target_include_directories(test_media_sender_deadline PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        target_compile_options(test_media_sender_deadline PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_deadline COMMAND test_media_sender_deadline)
        set_tests_properties(media_sender_deadline PROPERTIES TIMEOUT 30)
        add_test(NAME media_sender_deadline_controls
            COMMAND test_media_sender_deadline --controls)
        set_tests_properties(media_sender_deadline_controls PROPERTIES TIMEOUT 30)
        add_test(NAME media_sender_deadline_ceiling
            COMMAND test_media_sender_deadline --ceiling)
        set_tests_properties(media_sender_deadline_ceiling PROPERTIES TIMEOUT 30)
        # Pacing attribution: one production sender_hook == one drain pass,
        # driven against a real SimPair subscriber. Deterministic pump units.
        # The SimPair-driven tests below need moq-sim (MOQ_BUILD_SIM).
        if(TARGET moq::sim)
            add_executable(test_media_sender_pacing
                tests/test_media_sender_pacing.c)
            target_link_libraries(test_media_sender_pacing PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_pacing PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
            # The timeline-retry row beside a failed MPEG2TS completion.
            if(TARGET moq::mpeg2ts)
                target_compile_definitions(test_media_sender_pacing PRIVATE
                    MOQ_TEST_HAVE_MPEG2TS)
            endif()
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_sender_pacing PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_sender_pacing
                COMMAND test_media_sender_pacing)
        endif()

        add_executable(test_media_sender_mpeg2ts
            tests/test_media_sender_mpeg2ts.c)
        target_link_libraries(test_media_sender_mpeg2ts PRIVATE
            moq-service-sender-test-internals Threads::Threads)
        target_include_directories(test_media_sender_mpeg2ts PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
        if(TARGET moq::mpeg2ts)
            target_compile_definitions(test_media_sender_mpeg2ts PRIVATE
                MOQ_TEST_HAVE_MPEG2TS)
        endif()
        # The companion-refusal rows latch real sessions.
        if(TARGET moq::sim)
            target_link_libraries(test_media_sender_mpeg2ts PRIVATE moq::sim)
            target_compile_definitions(test_media_sender_mpeg2ts PRIVATE
                MOQ_TEST_HAVE_SIM)
        endif()
        target_compile_options(test_media_sender_mpeg2ts PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        add_test(NAME media_sender_mpeg2ts COMMAND test_media_sender_mpeg2ts)
        set_tests_properties(media_sender_mpeg2ts PROPERTIES TIMEOUT 60)

        if(TARGET moq::sim)
            add_executable(test_media_sender_reject
                tests/test_media_sender_reject.c)
            target_link_libraries(test_media_sender_reject PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_reject PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_reject
                COMMAND test_media_sender_reject)
        endif()

        # publish_paused: Forward 0 PUBLISH and demand on resume.
        if(TARGET moq::sim)
            add_executable(test_media_sender_publish_paused
                tests/test_media_sender_publish_paused.c)
            target_link_libraries(test_media_sender_publish_paused PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_publish_paused PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_publish_paused
                COMMAND test_media_sender_publish_paused)
        endif()

        # publish_before_ok: media before the peer answers each PUBLISH.
        if(TARGET moq::sim)
            add_executable(test_media_sender_publish_before_ok
                tests/test_media_sender_publish_before_ok.c)
            target_link_libraries(test_media_sender_publish_before_ok PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_publish_before_ok PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_publish_before_ok
                COMMAND test_media_sender_publish_before_ok)
        endif()

        # TRACK_STATUS, unserved requests, Track Properties and new-group
        # requests through the production sender hook.
        if(TARGET moq::sim)
            add_executable(test_media_sender_track_status
                tests/test_media_sender_track_status.c)
            target_link_libraries(test_media_sender_track_status PRIVATE
                moq-service-sender-test-internals moq::sim)
            target_include_directories(test_media_sender_track_status PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_track_status
                COMMAND test_media_sender_track_status)
        endif()

        # Automatic catalog-refresh test. Needs BOTH the sender and
        # receiver seams (a real sender publishes periodic catalogs; a real
        # receiver dedups them), so it links a combined internals object set
        # compiling the sender, receiver and endpoint sources ONCE with
        # both testing defines -- linking the two separate internals libs would
        # duplicate endpoint.c. Requires moq::msf and moq::sim.
        if(TARGET moq::sim)
            add_library(moq-service-refresh-test-internals OBJECT
                ${MOQ_MEDIA_SENDER_TEST_SOURCES} src/media_receiver.c
                src/media_receiver_order.c src/media_auth.c
                src/endpoint.c src/endpoint_uri.c ${_MOQ_SERVICE_LM_SOURCES})
            target_include_directories(moq-service-refresh-test-internals
                PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
                PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
            target_link_libraries(moq-service-refresh-test-internals
                PUBLIC moq::core moq::msf Threads::Threads
                       ${_MOQ_SERVICE_TS_LIBS} ${_MOQ_SERVICE_LM_LIBS})
            target_compile_definitions(moq-service-refresh-test-internals
                PRIVATE ${_MOQ_SERVICE_TS_DEFS} ${_MOQ_SERVICE_LM_DEFS}
                MOQ_MEDIA_SENDER_TESTING=1 MOQ_MEDIA_RECEIVER_TESTING=1
                ${_MOQ_SERVICE_FACADE_DEFS})
            target_link_libraries(moq-service-refresh-test-internals
                PUBLIC ${_MOQ_SERVICE_FACADE_LIBS})
            target_compile_features(moq-service-refresh-test-internals
                PUBLIC c_std_11)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(moq-service-refresh-test-internals PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()

            # A sender and a receiver on one endpoint: one reader for the
            # shared session's events, through the real pump hooks.
            add_executable(test_media_shared_endpoint
                tests/test_media_shared_endpoint.c)
            target_link_libraries(test_media_shared_endpoint PRIVATE
                moq-service-refresh-test-internals moq::sim)
            target_include_directories(test_media_shared_endpoint PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_shared_endpoint PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_shared_endpoint COMMAND test_media_shared_endpoint)
            set_tests_properties(media_shared_endpoint PROPERTIES TIMEOUT 30)

            add_executable(test_media_sender_refresh
                tests/test_media_sender_refresh.c)
            target_link_libraries(test_media_sender_refresh PRIVATE
                moq-service-refresh-test-internals moq::sim)
            target_include_directories(test_media_sender_refresh PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME media_sender_refresh
                COMMAND test_media_sender_refresh)

            add_executable(test_media_mpeg2ts tests/test_media_mpeg2ts.c
                ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
            target_link_libraries(test_media_mpeg2ts PRIVATE
                moq-service-refresh-test-internals moq::sim)
            target_include_directories(test_media_mpeg2ts PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/tests/support
                ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
            if(TARGET moq::mpeg2ts)
                target_compile_definitions(test_media_mpeg2ts PRIVATE
                    MOQ_TEST_HAVE_MPEG2TS)
            endif()
            target_compile_options(test_media_mpeg2ts PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            add_test(NAME media_mpeg2ts COMMAND test_media_mpeg2ts)
            set_tests_properties(media_mpeg2ts PROPERTIES TIMEOUT 120)

            # Late joiner on draft 22: the catalog bootstrap is the section
            # 3.5 join at the current group (SUBSCRIBE at the Next Object plus
            # a fill of the current group), rebuilt from the fill alone, and a
            # finite track ends with the fill counted in the Stream Count.
            add_executable(test_media_late_joiner_fill
                tests/test_media_late_joiner_fill.c)
            target_link_libraries(test_media_late_joiner_fill PRIVATE
                moq-service-refresh-test-internals moq::sim)
            target_include_directories(test_media_late_joiner_fill PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_media_late_joiner_fill PRIVATE -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME media_late_joiner_fill
                COMMAND test_media_late_joiner_fill)
            if(TARGET moq::playback)
                target_link_libraries(test_media_late_joiner_fill PRIVATE moq::playback)
                target_compile_definitions(test_media_late_joiner_fill PRIVATE
                    LJ_HAVE_PLAYBACK)
            endif()

            # LOCMAF end to end: a production sender's encoder and wire
            # buffers, and a production receiver's decoding, on every draft.
            if(TARGET moq::locmaf)
                add_executable(test_media_sender_locmaf
                    tests/test_media_sender_locmaf.c
                    ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
                target_link_libraries(test_media_sender_locmaf PRIVATE
                    moq-service-refresh-test-internals moq::sim)
                target_include_directories(test_media_sender_locmaf PRIVATE
                    ${PROJECT_SOURCE_DIR}/tests/unit
                    ${PROJECT_SOURCE_DIR}/tests/support)
                if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                    target_compile_options(test_media_sender_locmaf PRIVATE
                        -Wall -Wextra -Wpedantic
                        $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
                endif()
                add_test(NAME media_sender_locmaf COMMAND test_media_sender_locmaf)
                set_tests_properties(media_sender_locmaf PROPERTIES TIMEOUT 60
                    LABELS "service;locmaf")
            endif()

            # Negotiated-profile closure tests. Two independent directions
            # over the SAME substrate: a real sender's LOC-01 property bytes
            # checked against the pure oracle, and independently built bytes fed
            # to a real receiver. Both need the sender AND receiver seams plus a
            # real SimPair peer, which is exactly what the refresh internals
            # object set already provides. The np role objects are built in
            # tests/ (where the four-role policy scans them) and linked here.
            #
            # These tests assert the CORRECT per-draft contract, so the draft-18
            # halves FAIL until the encoder/decoder become version-aware. That is
            # deliberate: the failure records the contract gap; it is not a
            # pending feature.
            add_executable(test_np_closure_sender
                tests/test_np_closure_sender.c)
            target_link_libraries(test_np_closure_sender PRIVATE
                moq-service-refresh-test-internals moq::sim
                np_runner_obj np_builder_obj np_oracle_obj)
            target_include_directories(test_np_closure_sender PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/tests/support/np)
            add_test(NAME np_closure_sender COMMAND test_np_closure_sender)

            add_executable(test_np_closure_receiver
                tests/test_np_closure_receiver.c)
            target_link_libraries(test_np_closure_receiver PRIVATE
                moq-service-refresh-test-internals moq::sim
                np_runner_obj np_builder_obj np_oracle_obj)
            target_include_directories(test_np_closure_receiver PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/tests/support/np)
            add_test(NAME np_closure_receiver COMMAND test_np_closure_receiver)
        endif()

        # Run the installed-package C consumer against the shipping target too.
        add_executable(test_service_consumer_c tests/consumer/main.c)
        target_link_libraries(test_service_consumer_c PRIVATE moq::service)
        target_compile_features(test_service_consumer_c PRIVATE c_std_11)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_service_consumer_c PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME service_consumer_c COMMAND test_service_consumer_c)

        # C++17 public-header consumer: the service headers must compile,
        # link, and run from plain C++ (extern "C" surface only). Init-only,
        # no network -- the C++ mirror of tests/consumer/main.c. Skipped when
        # no C++ compiler is available.
        include(CheckLanguage)
        check_language(CXX)
        if(CMAKE_CXX_COMPILER)
            enable_language(CXX)
            add_executable(test_service_consumer_cxx
                tests/consumer/main_cxx.cpp)
            target_link_libraries(test_service_consumer_cxx PRIVATE
                moq::service)
            set_target_properties(test_service_consumer_cxx PROPERTIES
                CXX_STANDARD 17 CXX_STANDARD_REQUIRED ON)
            if(CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
                target_compile_options(test_service_consumer_cxx PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME service_consumer_cxx
                COMMAND test_service_consumer_cxx)
        endif()
    endif()

    # Lifecycle tests need a real network loopback: a threaded-picoquic
    # server on one side, the endpoint client on the other.
    if(MOQ_BUILD_PQ_THREADED)
        add_executable(test_endpoint_lifecycle tests/test_endpoint_lifecycle.c)
        target_link_libraries(test_endpoint_lifecycle PRIVATE
            moq::service moq::adapter-picoquic-threaded Threads::Threads)
        target_include_directories(test_endpoint_lifecycle PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        # endpoint_offer_expect.h reads the provider's draft-22 capability
        # under the facade definitions the service was built with.
        target_compile_definitions(test_endpoint_lifecycle PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        if(MOQ_BUILD_PICO_WT_MANAGED)
            # The offer actually sent, raw QUIC ALPN and WT-Available-Protocols,
            # recorded by a plain picoquic/h3zero server on loopback.
            add_executable(test_endpoint_offer_wire tests/test_endpoint_offer_wire.c)
            target_link_libraries(test_endpoint_offer_wire PRIVATE
                moq::service moq::adapter-picoquic-threaded
                moq::adapter-pico-wt-managed picoquic::picohttp-core
                Threads::Threads)
            target_include_directories(test_endpoint_offer_wire PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            add_test(NAME endpoint_offer_wire
                COMMAND test_endpoint_offer_wire
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(endpoint_offer_wire PROPERTIES
                LABELS "network" TIMEOUT 120 RESOURCE_LOCK service_network)
        endif()
        add_test(NAME endpoint_lifecycle
            COMMAND test_endpoint_lifecycle
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        # Real-UDP-socket tests with PID-derived port ranges are not safe to
        # run concurrently with each other; the shared RESOURCE_LOCK serializes
        # them under ctest -jN (LABELS alone do not).
        set_tests_properties(endpoint_lifecycle PROPERTIES
            LABELS "network" TIMEOUT 60 RESOURCE_LOCK service_network)

        # Idle managed-loopback discriminator for automatic catalog refresh:
        # a media_sender over a REAL pq_threaded endpoint whose catalog group
        # advances while idle only if the adapter wakes itself at the refresh
        # deadline. Public API only (shipping moq::service). Network.
        add_executable(test_media_sender_demand_refresh
            tests/test_media_sender_demand_refresh.c)
        target_link_libraries(test_media_sender_demand_refresh PRIVATE
            moq::service moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_sender_demand_refresh PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_sender_demand_refresh
            COMMAND test_media_sender_demand_refresh
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")

        add_executable(test_media_sender_idle_refresh
            tests/test_media_sender_idle_refresh.c)
        target_link_libraries(test_media_sender_idle_refresh PRIVATE
            moq::service moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_sender_idle_refresh PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_sender_idle_refresh
            COMMAND test_media_sender_idle_refresh
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(media_sender_idle_refresh PROPERTIES
            LABELS "network" TIMEOUT 60 RESOURCE_LOCK service_network)

        add_executable(test_media_receiver
            tests/test_media_receiver.c
            ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
        target_link_libraries(test_media_receiver PRIVATE
            moq::service moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_receiver PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_media_receiver PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME media_receiver
            COMMAND test_media_receiver
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(media_receiver PROPERTIES
            LABELS "network" TIMEOUT 60 RESOURCE_LOCK service_network)

        # MPEG-2 TS through the service tier over a real loopback, both
        # drafts: the sender's and the receiver's halves, each against a
        # raw-session server (media endpoints are clients; no relay here).
        if(TARGET moq::mpeg2ts)
            add_executable(test_media_mpeg2ts_loopback
                tests/test_media_mpeg2ts_loopback.c)
            target_link_libraries(test_media_mpeg2ts_loopback PRIVATE
                moq::service moq::adapter-picoquic-threaded moq::msf
                moq::mpeg2ts Threads::Threads)
            target_include_directories(test_media_mpeg2ts_loopback PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/media/mpeg2ts/tests)
            target_compile_options(test_media_mpeg2ts_loopback PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            add_test(NAME media_mpeg2ts_loopback
                COMMAND test_media_mpeg2ts_loopback
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(media_mpeg2ts_loopback PROPERTIES
                LABELS "network" TIMEOUT 120 RESOURCE_LOCK service_network)
        endif()

        # LOCMAF through the service tier over a real loopback, both drafts:
        # the sender's and the receiver's halves, each against a raw-session
        # server.
        if(TARGET moq::locmaf)
            add_executable(test_media_locmaf_loopback
                tests/test_media_locmaf_loopback.c
                ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
            target_link_libraries(test_media_locmaf_loopback PRIVATE
                moq::service moq::adapter-picoquic-threaded moq::msf
                moq::locmaf Threads::Threads)
            target_include_directories(test_media_locmaf_loopback PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit
                ${PROJECT_SOURCE_DIR}/tests/support)
            target_compile_options(test_media_locmaf_loopback PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            add_test(NAME media_locmaf_loopback
                COMMAND test_media_locmaf_loopback
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(media_locmaf_loopback PROPERTIES
                LABELS "network;locmaf" TIMEOUT 120 RESOURCE_LOCK service_network)
        endif()

        add_executable(test_media_receiver_subscribe
            tests/test_media_receiver_subscribe.c)
        target_link_libraries(test_media_receiver_subscribe PRIVATE
            moq::service moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_receiver_subscribe PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_receiver_subscribe
            COMMAND test_media_receiver_subscribe
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(media_receiver_subscribe PROPERTIES
            LABELS "network" TIMEOUT 60 RESOURCE_LOCK service_network)

        add_executable(test_media_sender
            tests/test_media_sender.c
            ${PROJECT_SOURCE_DIR}/tests/support/media_builders.c)
        target_link_libraries(test_media_sender PRIVATE
            moq::service moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_sender PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support)
        target_compile_definitions(test_media_sender PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        # Dedicated internals-linked cursor test: the ONLY network binary on
        # the MOQ_MEDIA_SENDER_TESTING rail (the production suite above links
        # the shipping moq::service). Narrowly scoped: one push-mode consumer,
        # one forced mid-generation WOULD_BLOCK.
        add_executable(test_media_sender_push_cursor
            tests/test_media_sender_push_cursor.c)
        target_link_libraries(test_media_sender_push_cursor PRIVATE
            moq-service-sender-test-internals
            moq::adapter-picoquic-threaded moq::msf
            Threads::Threads)
        target_include_directories(test_media_sender_push_cursor PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        add_test(NAME media_sender_push_cursor
            COMMAND test_media_sender_push_cursor
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(media_sender_push_cursor PROPERTIES
            LABELS "network" TIMEOUT 60 RESOURCE_LOCK service_network)

        add_test(NAME media_sender
            COMMAND test_media_sender
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(media_sender PROPERTIES
            LABELS "network" TIMEOUT 150 RESOURCE_LOCK service_network)

        # moq_endpoint_drain across a real sender's END handoff on the threaded
        # backend: the sender and endpoint test internals over the threaded
        # adapter's test-internals build (its stage hook), in place of the
        # shipped threaded adapter.
        if(TARGET moq-adapter-picoquic-threaded-test-internals)
            set(_stage_facade_libs ${_MOQ_SERVICE_FACADE_LIBS})
            list(REMOVE_ITEM _stage_facade_libs moq::adapter-picoquic-threaded)
            add_library(moq-service-sender-stage-test-internals OBJECT
                ${MOQ_MEDIA_SENDER_TEST_SOURCES} src/media_auth.c src/endpoint.c src/endpoint_uri.c)
            target_include_directories(moq-service-sender-stage-test-internals
                PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
                PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
            target_link_libraries(moq-service-sender-stage-test-internals
                PUBLIC moq::core moq::msf Threads::Threads ${_MOQ_SERVICE_TS_LIBS}
                       moq-adapter-picoquic-threaded-test-internals
                       ${_stage_facade_libs})
            target_compile_definitions(moq-service-sender-stage-test-internals
                PRIVATE ${_MOQ_SERVICE_TS_DEFS} MOQ_MEDIA_SENDER_TESTING=1
                        ${_MOQ_SERVICE_FACADE_DEFS})
            target_compile_features(moq-service-sender-stage-test-internals
                PUBLIC c_std_11)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(moq-service-sender-stage-test-internals PRIVATE
                    -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_executable(test_endpoint_drain_end_handoff
                tests/test_endpoint_drain_end_handoff.c)
            target_link_libraries(test_endpoint_drain_end_handoff PRIVATE
                moq-service-sender-stage-test-internals moq::msf Threads::Threads)
            target_include_directories(test_endpoint_drain_end_handoff PRIVATE
                ${PROJECT_SOURCE_DIR}/tests/unit)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_endpoint_drain_end_handoff PRIVATE
                    -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME endpoint_drain_end_handoff
                COMMAND test_endpoint_drain_end_handoff
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(endpoint_drain_end_handoff PROPERTIES
                LABELS "network" TIMEOUT 120 RESOURCE_LOCK service_network)
        endif()

        # pkg-config consumer: a plain C program built with ONLY
        # `pkg-config --cflags --libs libmoq5-service` from an install prefix --
        # the Meson/VLC consumption path. Reuses the WT adapter's installer
        # script (installs picoquic + libmoq to a temp prefix, then compiles the
        # consumer against the installed headers/libs; compile + link + run, no
        # network). Gated on a picoquic source tree (the script installs it) and
        # pkg-config being present. Skipped in mvfst/proxygen builds: no
        # libmoq5-service.pc is installed there (the static link chain pulls the
        # folly/fizz stack, which pkg-config cannot express -- see the .pc block).
        find_program(PKG_CONFIG_EXECUTABLE pkg-config)
        if(MOQ_PICOQUIC_SOURCE_DIR AND PKG_CONFIG_EXECUTABLE
           AND NOT MOQ_BUILD_ADAPTER_MVFST AND NOT MOQ_BUILD_ADAPTER_PROXYGEN
           AND NOT MOQ_BUILD_MSQUIC_MANAGED)
            set(_svc_openssl_root "")
            if(OPENSSL_SSL_LIBRARY)
                get_filename_component(_svc_o "${OPENSSL_SSL_LIBRARY}" DIRECTORY)
                get_filename_component(_svc_openssl_root "${_svc_o}" DIRECTORY)
            endif()
            include("${PROJECT_SOURCE_DIR}/tests/cmake/ConsumerBuildContext.cmake")
            set(_svc_abi_context "${CMAKE_CURRENT_BINARY_DIR}/consumer-abi-context.cmake")
            moq_write_consumer_abi_context("${_svc_abi_context}")
            include("${PROJECT_SOURCE_DIR}/tests/cmake/NestedToolchain.cmake")
            moq_nested_cxx_env(_svc_pkgconfig_cxx_env)
            add_test(NAME service_pkgconfig_consumer
                COMMAND ${CMAKE_COMMAND} -E env ${_svc_pkgconfig_cxx_env} bash
                    "${PROJECT_SOURCE_DIR}/adapters/pico_wt/tests/run_pkgconfig_consumer.sh"
                    "${CMAKE_COMMAND}"
                    "libmoq5-service"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer/main.c"
                    "${PROJECT_BINARY_DIR}"
                    "${MOQ_PICOQUIC_SOURCE_DIR}"
                    "${MOQ_PICOTLS_PREFIX}"
                    "${CMAKE_C_COMPILER}"
                    "${CMAKE_C_FLAGS}"
                    "${CMAKE_EXE_LINKER_FLAGS}"
                    "${CMAKE_BUILD_TYPE}"
                    "${_svc_openssl_root}"
                    "${CMAKE_CURRENT_BINARY_DIR}/pkgconfig-consumer-work"
                    "${CMAKE_INSTALL_LIBDIR}"
                    "${_svc_abi_context}")
            set_tests_properties(service_pkgconfig_consumer
                PROPERTIES TIMEOUT 600)
        endif()
    endif()

    # The same END handoff over the managed WebTransport facade -- registered
    # whenever managed WT is built, with or without the raw threaded backend: the
    # facade's test-internals build (MOQ_PICO_WT_TESTING stage hook) in
    # place of the shipped moq::adapter-pico-wt-managed, against a managed
    # WebTransport peer from the same build.
    if(TARGET moq-adapter-pico-wt-managed-test-internals)
        set(_stage_wt_facade_libs ${_MOQ_SERVICE_FACADE_LIBS})
        list(REMOVE_ITEM _stage_wt_facade_libs moq::adapter-pico-wt-managed)
        add_library(moq-service-sender-stage-wt-test-internals OBJECT
            ${MOQ_MEDIA_SENDER_TEST_SOURCES} src/media_auth.c src/endpoint.c src/endpoint_uri.c)
        target_include_directories(moq-service-sender-stage-wt-test-internals
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(moq-service-sender-stage-wt-test-internals
            PUBLIC moq::core moq::msf Threads::Threads ${_MOQ_SERVICE_TS_LIBS}
                   moq-adapter-pico-wt-managed-test-internals
                   ${_stage_wt_facade_libs})
        target_compile_definitions(moq-service-sender-stage-wt-test-internals
            PRIVATE ${_MOQ_SERVICE_TS_DEFS} MOQ_MEDIA_SENDER_TESTING=1
                    ${_MOQ_SERVICE_FACADE_DEFS})
        target_compile_features(moq-service-sender-stage-wt-test-internals
            PUBLIC c_std_11)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(moq-service-sender-stage-wt-test-internals PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_executable(test_endpoint_drain_end_handoff_wt
            tests/test_endpoint_drain_end_handoff.c)
        target_compile_definitions(test_endpoint_drain_end_handoff_wt PRIVATE
            END_BACKEND_WT=1)
        target_link_libraries(test_endpoint_drain_end_handoff_wt PRIVATE
            moq-service-sender-stage-wt-test-internals moq::msf Threads::Threads)
        target_include_directories(test_endpoint_drain_end_handoff_wt PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/adapters/pico_wt/tests)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_endpoint_drain_end_handoff_wt PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME endpoint_drain_end_handoff_wt
            COMMAND test_endpoint_drain_end_handoff_wt
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(endpoint_drain_end_handoff_wt PROPERTIES
            LABELS "network" TIMEOUT 120 RESOURCE_LOCK service_network)
    endif()

    # Explicit MsQuic backend selection over a real MsQuic loopback: the
    # endpoint client (backend = MSQUIC) against a managed MsQuic server peer,
    # one SUBSCRIBE + object + clean close. Self-signed certs into the build
    # dir (its own fixture -- the adapter's msquic_gen_certs lives in a
    # different tree). The server listens on port 0, which the facade picks
    # so IPv4 clients reach it (adapters/common/moq_listen_port.h), so no
    # port lock.
    if(MOQ_BUILD_MSQUIC_MANAGED)
        add_executable(test_endpoint_msquic_smoke
            tests/test_endpoint_msquic_smoke.c)
        target_link_libraries(test_endpoint_msquic_smoke PRIVATE
            moq::service moq::adapter-msquic-managed Threads::Threads)
        target_include_directories(test_endpoint_msquic_smoke PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support
            ${PROJECT_SOURCE_DIR}/adapters/msquic/tests)
        add_executable(test_endpoint_target_setup
            tests/test_endpoint_target_setup.c)
        target_link_libraries(test_endpoint_target_setup PRIVATE
            moq::service moq::adapter-msquic-managed Threads::Threads)
        target_compile_definitions(test_endpoint_target_setup PRIVATE
            ${_MOQ_SERVICE_FACADE_DEFS})
        target_include_directories(test_endpoint_target_setup PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support
            ${PROJECT_SOURCE_DIR}/adapters/msquic/tests)
        add_executable(test_endpoint_msquic_sender_teardown
            tests/test_endpoint_msquic_sender_teardown.c)
        target_link_libraries(test_endpoint_msquic_sender_teardown PRIVATE
            moq::service moq::adapter-msquic-managed Threads::Threads)
        target_include_directories(test_endpoint_msquic_sender_teardown PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support
            ${PROJECT_SOURCE_DIR}/adapters/msquic/tests)
        find_program(MOQ_OPENSSL openssl)
        if(MOQ_OPENSSL)
            add_test(NAME service_msquic_gen_certs
                COMMAND ${MOQ_OPENSSL} req -x509 -newkey rsa:2048
                    -sha256 -days 30 -nodes
                    -keyout ${CMAKE_CURRENT_BINARY_DIR}/msquic_key.pem
                    -out ${CMAKE_CURRENT_BINARY_DIR}/msquic_cert.pem
                    -subj /CN=localhost)
            set_tests_properties(service_msquic_gen_certs PROPERTIES
                FIXTURES_SETUP service_msquic_certs
                LABELS "network;msquic")
            add_test(NAME endpoint_msquic_smoke
                COMMAND test_endpoint_msquic_smoke
                    --cert ${CMAKE_CURRENT_BINARY_DIR}/msquic_cert.pem
                    --key ${CMAKE_CURRENT_BINARY_DIR}/msquic_key.pem)
            set_tests_properties(endpoint_msquic_smoke PROPERTIES
                FIXTURES_REQUIRED service_msquic_certs
                LABELS "network;msquic" TIMEOUT 120)
            # The same smoke while IPv4-only sockets hold much of the
            # ephemeral range (tests/support/port_shadow.c).
            if(NOT WIN32)
                add_test(NAME endpoint_msquic_smoke_port_shadow
                    COMMAND $<TARGET_FILE:moq_port_shadow> --
                        $<TARGET_FILE:test_endpoint_msquic_smoke>
                        --cert ${CMAKE_CURRENT_BINARY_DIR}/msquic_cert.pem
                        --key ${CMAKE_CURRENT_BINARY_DIR}/msquic_key.pem)
                # Every port-shadow test holds thousands of IPv4 ports for its run; two at
                # once can exhaust the ephemeral range, so they share one resource lock.
                set_tests_properties(endpoint_msquic_smoke_port_shadow PROPERTIES
                    FIXTURES_REQUIRED service_msquic_certs
                    LABELS "network;msquic" TIMEOUT 180
                    RESOURCE_LOCK ipv4_port_shadow)
            endif()
            add_test(NAME endpoint_target_setup
                COMMAND test_endpoint_target_setup
                    --cert ${CMAKE_CURRENT_BINARY_DIR}/msquic_cert.pem
                    --key ${CMAKE_CURRENT_BINARY_DIR}/msquic_key.pem)
            set_tests_properties(endpoint_target_setup PROPERTIES
                FIXTURES_REQUIRED service_msquic_certs
                LABELS "network;msquic" TIMEOUT 180)
            add_test(NAME endpoint_msquic_sender_teardown
                COMMAND test_endpoint_msquic_sender_teardown
                    --cert ${CMAKE_CURRENT_BINARY_DIR}/msquic_cert.pem
                    --key ${CMAKE_CURRENT_BINARY_DIR}/msquic_key.pem)
            set_tests_properties(endpoint_msquic_sender_teardown PROPERTIES
                FIXTURES_REQUIRED service_msquic_certs
                LABELS "network;msquic" TIMEOUT 120)
        endif()
    endif()

    # Explicit wtquic-over-MsQuic backend selection over a real WT loopback: the
    # endpoint client (backend = WTQUIC_MSQUIC) against the same facade in server
    # mode, one SUBSCRIBE + object + clean close, run once per draft with real
    # WT-Protocol negotiation. Cross-platform (wherever wtquic's MsQuic component
    # builds). Self-signed certs into the build dir; the server listens on port
    # 0, which the facade picks so IPv4 clients reach it
    # (adapters/common/moq_listen_port.h).
    if(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED)
        add_executable(test_endpoint_wtquic_msquic_smoke
            tests/test_endpoint_wtquic_msquic_smoke.c)
        target_link_libraries(test_endpoint_wtquic_msquic_smoke PRIVATE
            moq::service moq::adapter-wtquic-msquic-managed
            moq::adapter-wtquic wtq::msquic Threads::Threads)
        target_include_directories(test_endpoint_wtquic_msquic_smoke PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit
            ${PROJECT_SOURCE_DIR}/tests/support
            ${PROJECT_SOURCE_DIR}/adapters/wtquic/tests)
        find_program(MOQ_OPENSSL openssl)
        if(MOQ_OPENSSL)
            add_test(NAME service_wtquic_msquic_gen_certs
                COMMAND ${MOQ_OPENSSL} req -x509 -newkey rsa:2048
                    -sha256 -days 30 -nodes
                    -keyout ${CMAKE_CURRENT_BINARY_DIR}/wtquic_msquic_key.pem
                    -out ${CMAKE_CURRENT_BINARY_DIR}/wtquic_msquic_cert.pem
                    -subj /CN=localhost)
            set_tests_properties(service_wtquic_msquic_gen_certs PROPERTIES
                FIXTURES_SETUP service_wtquic_msquic_certs
                LABELS "network")
            add_test(NAME endpoint_wtquic_msquic_smoke
                COMMAND test_endpoint_wtquic_msquic_smoke
                    --cert ${CMAKE_CURRENT_BINARY_DIR}/wtquic_msquic_cert.pem
                    --key ${CMAKE_CURRENT_BINARY_DIR}/wtquic_msquic_key.pem)
            set_tests_properties(endpoint_wtquic_msquic_smoke PROPERTIES
                FIXTURES_REQUIRED service_wtquic_msquic_certs
                LABELS "network" TIMEOUT 120)
        endif()

        # Installed packaging: a relocated-prefix consumer that requests ONLY
        # COMPONENTS service (and, when the .pc is generated, the pkg-config
        # chain libmoq5-service -> libmoq5-wtquic-msquic-managed -> wtquic-msquic).
        # No injected -L: the wtquic-msquic dependency carries the MsQuic search
        # path. The .pc exists unless a CMake-only backend (mvfst/proxygen/direct
        # MsQuic) was also built.
        # This consumer pins that an installed picoquic is discovered FROM THE
        # PREFIX, and its negative control requires that dropping picoquic makes
        # the consumer fail to configure. Both only hold when the service build
        # actually pulls a picoquic-based facade (pico_wt or picoquic-threaded);
        # a wtquic-only service legitimately needs no picoquic, and the control
        # would then fire on a correct build. It also needs the caller-supplied
        # hints that materialize the installed picoquic. Register only when all
        # of that is true — an abort is not a result. A tree wanting this
        # coverage builds pico_wt/pq-threaded and passes
        # -DMOQ_PICOQUIC_SOURCE_DIR=... -DMOQ_PICOTLS_PREFIX=...
        if(MOQ_BUILD_PACKAGE_EXPORTS AND wtquic_DIR AND MOQ_PICOQUIC_SOURCE_DIR AND MOQ_PICOTLS_PREFIX
           AND (MOQ_BUILD_PICO_WT_MANAGED OR MOQ_BUILD_PQ_THREADED))
            get_filename_component(_svc_wtqm_prefix "${wtquic_DIR}" DIRECTORY)
            get_filename_component(_svc_wtqm_prefix "${_svc_wtqm_prefix}" DIRECTORY)
            get_filename_component(_svc_wtqm_prefix "${_svc_wtqm_prefix}" DIRECTORY)
            set(_svc_wtqm_do_pc OFF)
            if(NOT MOQ_BUILD_ADAPTER_MVFST AND NOT MOQ_BUILD_ADAPTER_PROXYGEN
               AND NOT MOQ_BUILD_MSQUIC_MANAGED)
                set(_svc_wtqm_do_pc ON)
            endif()
            # openssl root so the materialized picoquic (and the relocated
            # consumer link) find the same OpenSSL the build used.
            set(_svc_wtqm_ossl "")
            if(OPENSSL_SSL_LIBRARY)
                get_filename_component(_svc_wtqm_o "${OPENSSL_SSL_LIBRARY}" DIRECTORY)
                get_filename_component(_svc_wtqm_ossl "${_svc_wtqm_o}" DIRECTORY)
            endif()
            include("${PROJECT_SOURCE_DIR}/tests/cmake/ConsumerBuildContext.cmake")
            set(_svc_wtqm_context "${CMAKE_CURRENT_BINARY_DIR}/wtquic-msquic-consumer-context.cmake")
            moq_write_consumer_context("${_svc_wtqm_context}")
            add_test(NAME service_wtquic_msquic_install_consumer
                COMMAND ${CMAKE_COMMAND}
                    -DBUILD=${PROJECT_BINARY_DIR}
                    -DSRC=${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer
                    -DWORK=${CMAKE_CURRENT_BINARY_DIR}/wtquic-msquic-consumer-work
                    "-DCONSUMER_CONTEXT=${_svc_wtqm_context}"
                    "-DWTQUIC_PREFIX=${_svc_wtqm_prefix}"
                    "-DMSQUIC_DIR_HINT=${msquic_DIR}"
                    "-DPICOQUIC_SOURCE_DIR=${MOQ_PICOQUIC_SOURCE_DIR}"
                    "-DPICOTLS_PREFIX=${MOQ_PICOTLS_PREFIX}"
                    "-DOPENSSL_ROOT=${_svc_wtqm_ossl}"
                    "-DBUILD_TYPE=${CMAKE_BUILD_TYPE}"
                    -DC_COMPILER=${CMAKE_C_COMPILER}
                    -DDO_PKGCONFIG=${_svc_wtqm_do_pc}
                    -DLIBDIR=${CMAKE_INSTALL_LIBDIR}
                    -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/wtquic_msquic_install_consumer.cmake)
            set_tests_properties(service_wtquic_msquic_install_consumer PROPERTIES
                TIMEOUT 900)
        elseif(MOQ_BUILD_PACKAGE_EXPORTS AND wtquic_DIR)
            message(STATUS
                "service: skipping service_wtquic_msquic_install_consumer "
                "(needs a picoquic-based facade — pico_wt or picoquic-threaded — "
                "plus -DMOQ_PICOQUIC_SOURCE_DIR and -DMOQ_PICOTLS_PREFIX, so the "
                "installed picoquic it pins is genuinely a dependency)")
        endif()
    endif()

    # Explicit Network selection must propagate synchronous policy refusal.
    # No server, certificate, or MsQuic component is needed by this test.
    if(MOQ_BUILD_WTQUIC_NETWORK_MANAGED)
        add_executable(test_endpoint_wtquic_network_smoke
            tests/test_endpoint_wtquic_network_smoke.c)
        if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
            target_compile_options(test_endpoint_wtquic_network_smoke PRIVATE -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        target_link_libraries(test_endpoint_wtquic_network_smoke PRIVATE
            moq::service moq::adapter-wtquic-network-managed
            moq::adapter-wtquic Threads::Threads)
        target_include_directories(test_endpoint_wtquic_network_smoke PRIVATE
            ${PROJECT_SOURCE_DIR}/tests/unit)
        find_program(MOQ_OPENSSL openssl)
        if(MOQ_OPENSSL)
            add_test(NAME service_wtquic_network_gen_certs
                COMMAND ${MOQ_OPENSSL} req -x509 -newkey rsa:2048
                    -sha256 -days 30 -nodes
                    -keyout ${CMAKE_CURRENT_BINARY_DIR}/wtquic_network_key.pem
                    -out ${CMAKE_CURRENT_BINARY_DIR}/wtquic_network_cert.pem
                    -subj /CN=localhost)
            set_tests_properties(service_wtquic_network_gen_certs PROPERTIES
                FIXTURES_SETUP service_wtquic_network_certs
                LABELS "network")
        endif()
        add_test(NAME endpoint_wtquic_network_smoke
            COMMAND test_endpoint_wtquic_network_smoke)
        set_tests_properties(endpoint_wtquic_network_smoke PROPERTIES
            LABELS "policy" TIMEOUT 30)

        # One-shot WT smoke server for the .wtquicNetwork runtime proof
        # (test support only, never installed). It is a wtquic MsQuic
        # ATTACH peer, so it is gated on the msquic component being present
        # in the wtquic package (a network-only wtquic -- e.g. the iOS
        # build -- has no wtq::msquic and simply skips this peer). The
        # runtime proof itself is a STANDALONE Swift executable
        # (bindings/swift/Examples/WtquicNetworkRuntimeProof), driven by
        # scripts/check_wtquic_network_runtime.sh: Network.framework does not
        # establish connections inside an xctest host, so the proof must
        # run as a normal process, not a unit test.
        if(TARGET wtq::msquic)
            add_executable(wtquic_network_smoke_server tests/wtquic_network_smoke_server.c)
            # the publisher facade lives in moq::core; moq::loc encodes
            # the object properties; moq::msf only lends its header (the
            # catalog track-name constant)
            target_link_libraries(wtquic_network_smoke_server PRIVATE
                moq::adapter-wtquic moq::loc wtq::msquic Threads::Threads)
            target_include_directories(wtquic_network_smoke_server PRIVATE
                ${PROJECT_SOURCE_DIR}/media/msf/include
                ${PROJECT_SOURCE_DIR}/tests/support
                ${PROJECT_SOURCE_DIR}/adapters/wtquic/tests)
        endif()

        # NF-only installed packaging: CMake COMPONENTS service consumer
        # against a relocated prefix, plus (when the .pc is generated)
        # the pkg-config chain libmoq5-service ->
        # libmoq5-wtquic-network-managed -> wtquic-network.
        if(MOQ_BUILD_PACKAGE_EXPORTS AND wtquic_DIR)
            get_filename_component(_svc_wtq_prefix "${wtquic_DIR}" DIRECTORY)
            get_filename_component(_svc_wtq_prefix "${_svc_wtq_prefix}" DIRECTORY)
            get_filename_component(_svc_wtq_prefix "${_svc_wtq_prefix}" DIRECTORY)
            set(_svc_wtq_do_pc OFF)
            if(NOT MOQ_BUILD_ADAPTER_MVFST AND NOT MOQ_BUILD_ADAPTER_PROXYGEN
               AND NOT MOQ_BUILD_MSQUIC_MANAGED)
                set(_svc_wtq_do_pc ON)
            endif()
            set(_svc_wtq_ossl "")
            if(OPENSSL_SSL_LIBRARY)
                get_filename_component(_svc_wtq_o "${OPENSSL_SSL_LIBRARY}" DIRECTORY)
                get_filename_component(_svc_wtq_ossl "${_svc_wtq_o}" DIRECTORY)
            endif()
            include("${PROJECT_SOURCE_DIR}/tests/cmake/ConsumerBuildContext.cmake")
            set(_svc_consumer_context "${CMAKE_CURRENT_BINARY_DIR}/consumer-context.cmake")
            moq_write_consumer_context("${_svc_consumer_context}")
            add_test(NAME service_wtquic_network_install_consumer
                COMMAND ${CMAKE_COMMAND}
                    -DBUILD=${PROJECT_BINARY_DIR}
                    -DSRC=${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer
                    -DWORK=${CMAKE_CURRENT_BINARY_DIR}/wtquic-network-consumer-work
                    "-DCONSUMER_CONTEXT=${_svc_consumer_context}"
                    "-DWTQUIC_PREFIX=${_svc_wtq_prefix}"
                    "-DMSQUIC_DIR_HINT=${msquic_DIR}"
                    "-DPICOQUIC_SOURCE_DIR=${MOQ_PICOQUIC_SOURCE_DIR}"
                    "-DPICOTLS_PREFIX=${MOQ_PICOTLS_PREFIX}"
                    "-DOPENSSL_ROOT=${_svc_wtq_ossl}"
                    "-DBUILD_TYPE=${CMAKE_BUILD_TYPE}"
                    -DC_COMPILER=${CMAKE_C_COMPILER}
                    -DDO_PKGCONFIG=${_svc_wtq_do_pc}
                    -DLIBDIR=${CMAKE_INSTALL_LIBDIR}
                    -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/wtquic_network_install_consumer.cmake)
            set_tests_properties(service_wtquic_network_install_consumer PROPERTIES
                TIMEOUT 900)
        endif()
    endif()
endif()
