include("${PROJECT_SOURCE_DIR}/cmake/MoqComponentExports.cmake")

# moq-adapter-pico-wt: picoquic WebTransport adapter for libmoq.
#
# Optional. Requires MOQ_BUILD_ADAPTER_PICO_WT=ON and
# MOQ_BUILD_ADAPTER_PICOQUIC=ON (for FindPicoquic + picohttp-core).
#
# Experimental. Consumable via
# find_package(libmoq5 COMPONENTS adapter-pico-wt) from both the build
# tree (CMAKE_PREFIX_PATH=<build-dir>) and an install prefix.

# picohttp-core (picoquic HTTP/3) is the WebTransport dependency. Its presence
# is the contract of FindPicoquic.cmake, which normalizes it to
# picoquic::picohttp-core or fails early with an actionable message when the
# installed picoquic lacks HTTP support -- so by here it is guaranteed. The
# guard below is a belt-and-suspenders assertion, not the primary diagnostic.
if(NOT TARGET picoquic::picohttp-core)
    message(FATAL_ERROR
        "picoquic::picohttp-core not available. find_package(Picoquic) must run "
        "with MOQ_BUILD_ADAPTER_PICO_WT=ON (it guarantees this target or fails "
        "with a precise message).")
endif()
set(_PICOHTTP picoquic::picohttp-core)

add_library(moq-adapter-pico-wt
    pico_wt_endpoint.c
    ../common/moq_pq_send_queue.c
    pico_wt_adapter.c
)

add_library(moq::adapter-pico-wt ALIAS moq-adapter-pico-wt)

target_include_directories(moq-adapter-pico-wt
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
)

# Public headers include the provider's HTTP/3 headers in both package forms.
target_link_libraries(moq-adapter-pico-wt PUBLIC moq::core ${_PICOHTTP})

# Export public symbols past C_VISIBILITY_PRESET hidden (MOQ_API).
target_compile_definitions(moq-adapter-pico-wt PRIVATE MOQ_BUILDING)

set_target_properties(moq-adapter-pico-wt PROPERTIES
    C_VISIBILITY_PRESET hidden
    OUTPUT_NAME moq5-adapter-pico-wt
)

if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    target_compile_options(moq-adapter-pico-wt PRIVATE
        -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
elseif(MSVC)
    target_compile_options(moq-adapter-pico-wt PRIVATE $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:/WX>)
endif()

# Each facade retains its existing component/module; foreign HTTP targets are
# referenced through their provider's own native export set.
moq_export_component(moq-adapter-pico-wt adapter-pico-wt libmoq5PicoWtAdapterTargets)

# Public attach-mode header only. Internal headers (pico_wt_adapter.h,
# pico_wt_endpoint.h) live outside include/. pico_wt_managed.h is
# excluded here and installed explicitly in the managed block below, so
# it ships only when MOQ_BUILD_PICO_WT_MANAGED=ON.
install(DIRECTORY include/moq
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.h"
    PATTERN "pico_wt_managed.h" EXCLUDE)

# -- pkg-config (for Meson/autotools consumers) -----------------------
# Optional component .pc files (the core libmoq5.pc is generated in the
# root CMakeLists. PicoQUIC ships no .pc, so its selected provider closure is
# embedded here using the same helper as libmoq5.pc.
# picohttp-core uses picoquic-log (picoquic_set_qlog). The managed client's
# file lists moq5-adapter-picoquic and takes this closure through Requires.
set(_picowt_pc_targets moq-adapter-pico-wt)
if(MOQ_BUILD_PICO_WT_MANAGED)
    list(APPEND _picowt_pc_targets moq-adapter-picoquic)
endif()
moq_picoquic_pkgconfig_libs(LIBMOQ_PICOWT_DEP_LIBS WITH_LOG
    TARGETS ${_picowt_pc_targets})
moq_picoquic_pkgconfig_cflags(_picowt_dep_cflags)
set(LIBMOQ_PICOWT_DEP_CFLAGS "")
if(_picowt_dep_cflags)
    set(LIBMOQ_PICOWT_DEP_CFLAGS " ${_picowt_dep_cflags}")
endif()
moq_pkgconfig_static_cflags(LIBMOQ_PICOWT_PC_DEFINES)
# Relocatable prefix: the .pc lands at <prefix>/<libdir>/pkgconfig, so the
# up-path from ${pcfiledir} back to <prefix> is (libdir depth + 1) levels.
# Computing it from CMAKE_INSTALL_LIBDIR handles lib, lib64, and multiarch
# dirs like lib/x86_64-linux-gnu. Shared by both pico WT .pc files.
string(REPLACE "/" ";" _picowt_libdir_parts "${CMAKE_INSTALL_LIBDIR}")
list(LENGTH _picowt_libdir_parts _picowt_libdir_depth)
math(EXPR _picowt_pc_ascents "${_picowt_libdir_depth} + 1")
set(LIBMOQ_PICOWT_PC_UP "..")
foreach(_picowt_i RANGE 2 ${_picowt_pc_ascents})
    string(APPEND LIBMOQ_PICOWT_PC_UP "/..")
endforeach()
configure_file(
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/libmoq5-pico-wt.pc.in
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-pico-wt.pc
    @ONLY)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-pico-wt.pc
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)

# -- Tests -----------------------------------------------------------
if(MOQ_BUILD_TESTS)
    include("${PROJECT_SOURCE_DIR}/tests/cmake/ConsumerBuildContext.cmake")
    set(_picowt_abi_context "${CMAKE_CURRENT_BINARY_DIR}/consumer-abi-context.cmake")
    moq_write_consumer_abi_context("${_picowt_abi_context}")
    # Children that link this build's archives also take its OpenSSL selection.
    include("${PROJECT_SOURCE_DIR}/tests/cmake/ConsumerProviderContext.cmake")
    set(_picowt_openssl_context "${CMAKE_CURRENT_BINARY_DIR}/consumer-openssl-context.cmake")
    moq_write_consumer_openssl_context("${_picowt_openssl_context}")

    # Exercise the actual dependency parser used for WebTransport capsules.
    add_executable(test_pico_wt_capsule_sequence tests/test_pico_wt_capsule_sequence.c)
    target_link_libraries(test_pico_wt_capsule_sequence PRIVATE ${_PICOHTTP})
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_capsule_sequence PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_capsule_sequence COMMAND test_pico_wt_capsule_sequence)
    set_tests_properties(pico_wt_capsule_sequence PROPERTIES TIMEOUT 30)

    # Public-header smoke: no internal header or deterministic-sim dependency.
    add_executable(test_pico_wt_public_compile
        tests/test_pico_wt_public_compile.c
    )
    # Link ONLY the adapter — proves moq::adapter-pico-wt propagates
    # the picohttp/h3zero include dirs its public header requires.
    target_link_libraries(test_pico_wt_public_compile PRIVATE
        moq::adapter-pico-wt
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_public_compile PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_public_compile
             COMMAND test_pico_wt_public_compile)
    set_tests_properties(pico_wt_public_compile PROPERTIES TIMEOUT 30)
endif()

# FindPicoquic WebTransport dependency contract: a picoquic core target without
# picohttp must fail in FindPicoquic with a precise message (not as a generic
# "target not found" later in this file), and a non-namespaced picohttp-core
# must normalize to picoquic::picohttp-core. Hermetic (no picoquic install).
if(MOQ_BUILD_TESTS)
    add_test(NAME pico_wt_findpicoquic_http_contract
        COMMAND bash
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_findpicoquic_http_contract.sh"
            "${PROJECT_SOURCE_DIR}/cmake/FindPicoquic.cmake"
            "${CMAKE_COMMAND}")
    set_tests_properties(pico_wt_findpicoquic_http_contract
        PROPERTIES TIMEOUT 120)
endif()

# Build-tree consumer test: a throwaway downstream project that
# resolves the adapter via find_package(libmoq5 COMPONENTS
# adapter-pico-wt) against the build tree, includes ONLY
# <moq/pico_wt.h>, and links ONLY moq::adapter-pico-wt. Proves the
# build-tree package is consumable end to end. Registered when this build
# has picoquic source (with MOQ_BUILD_ADAPTER_PICO_WT=ON, BUILD_HTTP defines
# picohttp-core). The build-tree package imports this build's picoquic targets,
# so these C-only consumers take only the C toolchain, the ABI and OpenSSL
# contexts and the prefix path. The install-tree tests below build picoquic
# again and get this tree's C++ compiler too (see
# tests/cmake/NestedToolchain.cmake).
include("${PROJECT_SOURCE_DIR}/tests/cmake/NestedToolchain.cmake")
moq_nested_cxx_env(_picowt_nested_cxx_env)

if(MOQ_BUILD_TESTS AND MOQ_BUILD_PACKAGE_EXPORTS AND MOQ_PICOQUIC_SOURCE_DIR)
    set(_picowt_consumer_src "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer")
    set(_picowt_consumer_bld "${CMAKE_CURRENT_BINARY_DIR}/consumer-test-build")
    # Forward the parent's compile/link flags and build type so an
    # ASAN parent build produces an ASAN-consistent consumer (it links
    # the parent's instrumented .a files; mismatched instrumentation
    # would fail to link). Its OpenSSL selection comes with the parent's
    # OpenSSL context, as for the managed consumers, and the SDK sysroot
    # is passed only when targeting Apple.
    set(_picowt_consumer_sysroot "")
    if(APPLE)
        set(_picowt_consumer_sysroot " -DCMAKE_OSX_SYSROOT='${CMAKE_OSX_SYSROOT}'")
    endif()
    add_test(NAME pico_wt_adapter_consumer
        COMMAND ${CMAKE_COMMAND} -E env bash -c
            "set -e; \
             '${CMAKE_COMMAND}' -E rm -rf '${_picowt_consumer_bld}'; \
             '${CMAKE_COMMAND}' -C '${_picowt_abi_context}' \
                 -C '${_picowt_openssl_context}' -S '${_picowt_consumer_src}' \
                 -B '${_picowt_consumer_bld}' \
                 -DCMAKE_PREFIX_PATH='${PROJECT_BINARY_DIR}' \
                 -DCMAKE_C_COMPILER='${CMAKE_C_COMPILER}' \
                 -DCMAKE_C_FLAGS='${CMAKE_C_FLAGS}' \
                 -DCMAKE_EXE_LINKER_FLAGS='${CMAKE_EXE_LINKER_FLAGS}' \
                 -DCMAKE_BUILD_TYPE='${CMAKE_BUILD_TYPE}'${_picowt_consumer_sysroot} \
                 -DMOQ_CONSUMER_WARNINGS_AS_ERRORS='${MOQ_WARNINGS_AS_ERRORS}' && \
             '${CMAKE_COMMAND}' --build '${_picowt_consumer_bld}' && \
             '${_picowt_consumer_bld}/moq_pico_wt_adapter_consumer_test'")
    set_tests_properties(pico_wt_adapter_consumer PROPERTIES TIMEOUT 180)
    include("${PROJECT_SOURCE_DIR}/tests/cmake/RejectConsumerWarnings.cmake")
    moq_test_reject_consumer_warnings(pico_wt_adapter_consumer)
endif()

# Install-tree consumer test: installs a BUILD_HTTP picoquic and libmoq
# to a temp prefix, then verifies install-tree consumption by building
# the consumer against THAT prefix using picoquic's installed HTTP
# headers. Guards the install promotion end to end.
if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR)
    # Derive an OpenSSL root hint for the standalone picoquic install.
    set(_picowt_openssl_root "")
    if(OPENSSL_SSL_LIBRARY)
        get_filename_component(_o "${OPENSSL_SSL_LIBRARY}" DIRECTORY)
        get_filename_component(_picowt_openssl_root "${_o}" DIRECTORY)
    endif()
    if(MOQ_BUILD_PACKAGE_EXPORTS)
    add_test(NAME pico_wt_install_consumer
        COMMAND ${CMAKE_COMMAND} -E env ${_picowt_nested_cxx_env} bash
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_install_consumer.sh"
            "${CMAKE_COMMAND}"
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer"
            "${PROJECT_BINARY_DIR}"
            "${MOQ_PICOQUIC_SOURCE_DIR}"
            "${MOQ_PICOTLS_PREFIX}"
            "${CMAKE_C_COMPILER}"
            "${CMAKE_C_FLAGS}"
            "${CMAKE_EXE_LINKER_FLAGS}"
            "${CMAKE_BUILD_TYPE}"
            "${_picowt_openssl_root}"
            "${CMAKE_CURRENT_BINARY_DIR}/install-consumer-work"
            "${CMAKE_INSTALL_INCLUDEDIR}"
            "${_picowt_abi_context}")
    set_tests_properties(pico_wt_install_consumer PROPERTIES TIMEOUT 600)
    endif()

    # pkg-config consumer (attach): a plain C program built with only
    # `pkg-config --cflags --libs libmoq5-pico-wt` from the install prefix.
    find_program(PKG_CONFIG_EXECUTABLE pkg-config)
    if(PKG_CONFIG_EXECUTABLE)
        add_test(NAME pico_wt_pkgconfig_consumer
            COMMAND ${CMAKE_COMMAND} -E env ${_picowt_nested_cxx_env} bash
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_pkgconfig_consumer.sh"
                "${CMAKE_COMMAND}"
                "libmoq5-pico-wt"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer/main.c"
                "${PROJECT_BINARY_DIR}"
                "${MOQ_PICOQUIC_SOURCE_DIR}"
                "${MOQ_PICOTLS_PREFIX}"
                "${CMAKE_C_COMPILER}"
                "${CMAKE_C_FLAGS}"
                "${CMAKE_EXE_LINKER_FLAGS}"
                "${CMAKE_BUILD_TYPE}"
                "${_picowt_openssl_root}"
                "${CMAKE_CURRENT_BINARY_DIR}/pkgconfig-consumer-work"
                "${CMAKE_INSTALL_LIBDIR}"
                "${_picowt_abi_context}")
        set_tests_properties(pico_wt_pkgconfig_consumer PROPERTIES TIMEOUT 600)
    endif()
endif()

# Loopback test requires picoquic-test for deterministic simulation.
# Enabled via MOQ_PICO_WT_BUILD_LOOPBACK=ON (see root CMakeLists).
if(MOQ_BUILD_TESTS AND TARGET picoquic-test AND MOQ_PICOQUIC_SOURCE_DIR)
    add_executable(test_pico_wt_loopback
        tests/test_pico_wt_loopback.c
        tests/pico_wt_harness.c
    )
    target_include_directories(test_pico_wt_loopback PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_loopback PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_loopback PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_loopback PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_loopback COMMAND test_pico_wt_loopback)
    set_tests_properties(pico_wt_loopback PROPERTIES TIMEOUT 30)

    if(TARGET moq::adapter-picoquic)
        add_executable(test_outbound_stream_credit
            tests/test_outbound_stream_credit.c tests/pico_wt_harness.c)
        target_include_directories(test_outbound_stream_credit PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        target_link_libraries(test_outbound_stream_credit PRIVATE
            moq::adapter-pico-wt moq::adapter-picoquic picoquic-test)
        target_compile_definitions(test_outbound_stream_credit PRIVATE
            PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_outbound_stream_credit PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        foreach(cell raw-uni raw-bidi wt-uni wt-bidi raw-reset wt-reset raw-bidi-cancel)
            string(REPLACE "-" "_" suffix "${cell}")
            add_test(NAME outbound_credit_${suffix}
                COMMAND test_outbound_stream_credit ${cell})
            set_tests_properties(outbound_credit_${suffix} PROPERTIES TIMEOUT 60)
        endforeach()
    endif()

    # The loopback rows that construct an endpoint directly call the
    # adapter's private endpoint constructor, which the shipping library does
    # not export. They run in this build, which compiles the adapter sources
    # in (the same closure as test_pico_wt_d18); every other loopback row
    # runs above against the shipping library.
    add_executable(test_pico_wt_loopback_private
        tests/test_pico_wt_loopback.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    # The adapter sources are compiled into this executable, so their public
    # functions are defined here rather than imported from the adapter DLL.
    # MOQ_STATIC declares every MOQ_API function without import or export
    # decoration: the local adapter definitions match their declarations, and
    # the calls into the core resolve through its import library (the core
    # exports functions only, no data). It changes nothing on ELF or Mach-O,
    # where MOQ_API is a default-visibility attribute either way.
    target_compile_definitions(test_pico_wt_loopback_private PRIVATE
        MOQ_PICO_WT_LOOPBACK_PRIVATE
        MOQ_STATIC
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    target_include_directories(test_pico_wt_loopback_private PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_loopback_private PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_loopback_private PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_loopback_private COMMAND test_pico_wt_loopback_private)
    set_tests_properties(pico_wt_loopback_private PROPERTIES TIMEOUT 30)

    # One WebTransport session per QUIC connection: the client and server
    # limits, and the slot the attach adapter releases when it detaches.
    add_executable(test_pico_wt_one_session
        tests/test_pico_wt_one_session.c
        tests/pico_wt_harness.c
    )
    target_include_directories(test_pico_wt_one_session PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_one_session PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_one_session PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_one_session PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_one_session COMMAND test_pico_wt_one_session)
    set_tests_properties(pico_wt_one_session PROPERTIES TIMEOUT 30)

    # Reliable resets over the real WebTransport transport: a MoQ stream
    # reset in the pass that opened it still delivers its header (the WT
    # preamble plus the MoQ header are the reliable size) where reliable
    # reset was genuinely negotiated.
    add_executable(test_pico_wt_reliable_reset
        tests/test_pico_wt_reliable_reset.c
        tests/pico_wt_harness.c
    )
    target_include_directories(test_pico_wt_reliable_reset PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_reliable_reset PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_reliable_reset PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_reliable_reset PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_reliable_reset COMMAND test_pico_wt_reliable_reset)
    set_tests_properties(pico_wt_reliable_reset PROPERTIES TIMEOUT 120)

    include(${PROJECT_SOURCE_DIR}/cmake/MoqPicoquicTerminalTests.cmake)
    moq_add_picoquic_terminal_tests(pico_wt moq::adapter-pico-wt)

    # Draft-18 over the real WT transport in the deterministic sim:
    # symmetric uni-control establish, request-bidi routing, subgroup
    # data delivery (draft-16 run as the harness control).
    # Recompiles the adapter sources so the test build can observe the
    # peer's RESET/STOP callbacks at their boundary (MOQ_PICO_WT_TESTING);
    # the observers are absent from the shipped library.
    add_executable(test_pico_wt_d18
        tests/test_pico_wt_d18.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_d18 PRIVATE
        MOQ_PICO_WT_TESTING)
    target_include_directories(test_pico_wt_d18 PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_d18 PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_d18 PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_d18 PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_d18 COMMAND test_pico_wt_d18)
    set_tests_properties(pico_wt_d18 PROPERTIES TIMEOUT 30)

    # WT protocol-token negotiation (WT-Available-Protocols
    # emit + selected WT-Protocol readback) against a strict in-sim server.
    add_executable(test_pico_wt_protocol_nego
        tests/test_pico_wt_protocol_nego.c
    )
    target_include_directories(test_pico_wt_protocol_nego PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_protocol_nego PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_protocol_nego PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_protocol_nego PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_protocol_nego COMMAND test_pico_wt_protocol_nego)
    set_tests_properties(pico_wt_protocol_nego PROPERTIES TIMEOUT 30)

    add_executable(test_pico_wt_conformance
        tests/test_pico_wt_conformance.c
        tests/pico_wt_conformance_pair.c
        tests/pico_wt_harness.c
        ${PROJECT_SOURCE_DIR}/tests/conformance/conformance_scenarios.c
    )
    target_include_directories(test_pico_wt_conformance PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
        ${PROJECT_SOURCE_DIR}/tests/conformance
    )
    target_link_libraries(test_pico_wt_conformance PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_conformance PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_conformance PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_conformance COMMAND test_pico_wt_conformance)
    set_tests_properties(pico_wt_conformance PROPERTIES TIMEOUT 60)

    # Inbound receive backpressure + capacity invariance. Needs the adapter's
    # internal header for the per-stream receive state assertions and the
    # send queue's internal occupancy query, so it compiles the adapter and
    # queue sources into the test (as the lifecycle and draft-18 tests do)
    # instead of relying on symbols the shipped library does not export.
    add_executable(test_pico_wt_backpressure
        tests/test_pico_wt_backpressure.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_backpressure PRIVATE
        MOQ_PICO_WT_TESTING)
    target_include_directories(test_pico_wt_backpressure PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_backpressure PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_backpressure PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_backpressure PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_backpressure COMMAND test_pico_wt_backpressure)
    set_tests_properties(pico_wt_backpressure PROPERTIES TIMEOUT 180)

    # Shared send admission over the real adapter: its queue kept full, the
    # capability advertised and withdrawn, what the subscriber receives
    # compared, coalesced and standalone FINs while the budget is spent.
    # Compiles the adapter sources in, as the backpressure test does, for the
    # connection's endpoint vtable and queue.
    add_executable(test_pico_wt_shared_admission
        tests/test_pico_wt_shared_admission.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_shared_admission PRIVATE
        MOQ_PICO_WT_TESTING
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    target_include_directories(test_pico_wt_shared_admission PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_shared_admission PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_shared_admission PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_shared_admission COMMAND test_pico_wt_shared_admission)
    set_tests_properties(pico_wt_shared_admission PROPERTIES TIMEOUT 300)

    # A FETCH response its fetcher stopped reading: live data still arrives,
    # and the send queue holds no more of the response than one stream's
    # share.
    add_executable(test_pico_wt_parked_fetch
        tests/test_pico_wt_parked_fetch.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_parked_fetch PRIVATE
        MOQ_PICO_WT_TESTING
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    target_include_directories(test_pico_wt_parked_fetch PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_parked_fetch PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_parked_fetch PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_parked_fetch COMMAND test_pico_wt_parked_fetch)
    set_tests_properties(pico_wt_parked_fetch PROPERTIES TIMEOUT 300)

    # Receive-backpressure lifecycle: what happens to a paused stream on FIN,
    # RESET, STOP_SENDING, teardown, and before the connection is READY.
    # Recompiles the adapter sources so the test build can reach the
    # MOQ_PICO_WT_TESTING dispatch hook. The hook is absent from the shipped
    # library and no symbol is exported from it.
    add_executable(test_pico_wt_rx_lifecycle
        tests/test_pico_wt_rx_lifecycle.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_rx_lifecycle PRIVATE
        MOQ_PICO_WT_TESTING)
    target_include_directories(test_pico_wt_rx_lifecycle PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_rx_lifecycle PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    target_compile_definitions(test_pico_wt_rx_lifecycle PRIVATE
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_rx_lifecycle PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_rx_lifecycle COMMAND test_pico_wt_rx_lifecycle)

    # The end of a stopped WT data stream over real picoquic + h3zero.
    add_executable(test_pico_wt_stop_release
        tests/test_pico_wt_stop_release.c
        tests/pico_wt_harness.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_stop_release PRIVATE
        MOQ_PICO_WT_TESTING
        PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
    target_include_directories(test_pico_wt_stop_release PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
    )
    target_link_libraries(test_pico_wt_stop_release PRIVATE
        moq::adapter-pico-wt
        picoquic-test
    )
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_stop_release PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_stop_release COMMAND test_pico_wt_stop_release)
    set_tests_properties(pico_wt_stop_release PROPERTIES TIMEOUT 120)
    set_tests_properties(pico_wt_rx_lifecycle PROPERTIES TIMEOUT 180)
endif()

# Receive admission does not need the picoquic simulation harness.
if(MOQ_BUILD_TESTS)
    # Receive admission (MOQ_TRANSPORT_CAP_HOLD_INPUT): the fetcher attached
    # to the adapter through the real bridge, picoquic/h3zero stubbed, a raw
    # publisher over the fake transport endpoint relayed in. Recompiles the
    # adapter sources with MOQ_PICO_WT_TESTING for the capability seam; links
    # no picoquic library (headers only), needs no simulation harness, and
    # exports nothing.
    if(TARGET picoquic::picoquic-core)
        set(_PW_HOLD_CORE_INC picoquic::picoquic-core)
    else()
        set(_PW_HOLD_CORE_INC picoquic-core)
    endif()
    add_executable(test_pico_wt_hold_input
        tests/test_pico_wt_hold_input.c
        pico_wt_adapter.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_hold_input PRIVATE
        MOQ_BUILDING MOQ_PICO_WT_TESTING)
    target_include_directories(test_pico_wt_hold_input PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${CMAKE_CURRENT_SOURCE_DIR}/tests
        ${PROJECT_SOURCE_DIR}/tests/support
        $<TARGET_PROPERTY:${_PICOHTTP},INTERFACE_INCLUDE_DIRECTORIES>
        $<TARGET_PROPERTY:${_PW_HOLD_CORE_INC},INTERFACE_INCLUDE_DIRECTORIES>
    )
    target_link_libraries(test_pico_wt_hold_input PRIVATE moq::core)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_hold_input PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_hold_input COMMAND test_pico_wt_hold_input)

    # A reliable reset after the FIN was pushed: the endpoint and send queue
    # with picoquic/h3zero stubbed, so provide-data (credit) runs only when a
    # row asks for it. Pins the MoQ reliable size kept in the queue and the
    # WebTransport preamble added once at the provider.
    add_executable(test_pico_wt_reset_after_fin
        tests/test_pico_wt_reset_after_fin.c
        pico_wt_endpoint.c
        ../common/moq_pq_send_queue.c
    )
    target_compile_definitions(test_pico_wt_reset_after_fin PRIVATE MOQ_STATIC)
    target_include_directories(test_pico_wt_reset_after_fin PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        $<TARGET_PROPERTY:${_PICOHTTP},INTERFACE_INCLUDE_DIRECTORIES>
        $<TARGET_PROPERTY:${_PW_HOLD_CORE_INC},INTERFACE_INCLUDE_DIRECTORIES>
    )
    target_link_libraries(test_pico_wt_reset_after_fin PRIVATE moq::core)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_pico_wt_reset_after_fin PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME pico_wt_reset_after_fin COMMAND test_pico_wt_reset_after_fin)
endif()

# -- Managed facade -------------------------------------------------
# Optional helper that owns the QUIC context, network thread, WT
# CONNECT, and MoQ session/adapter behind a small C facade. Installed
# (CMake-only, experimental) when MOQ_BUILD_PICO_WT_MANAGED=ON.
if(MOQ_BUILD_PICO_WT_MANAGED)
    find_package(Threads REQUIRED)
    if(TARGET picoquic::picoquic-core)
        set(_PICO_CORE picoquic::picoquic-core)
    elseif(TARGET picoquic-core)
        set(_PICO_CORE picoquic-core)
    else()
        message(FATAL_ERROR
            "picoquic-core target not found for pico_wt managed")
    endif()

    add_library(moq-adapter-pico-wt-managed pico_wt_managed.c)
    add_library(moq::adapter-pico-wt-managed ALIAS
                moq-adapter-pico-wt-managed)
    target_include_directories(moq-adapter-pico-wt-managed
        PUBLIC
            $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
            $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    # The managed drain (moq_endpoint_drain) computes its "stream backlog
    # empty" predicate locally in moq_pq_stream_backlog.h, which intentionally
    # reads picoquic's private stream state from picoquic_internal.h. picoquic
    # does not install that header, so this adapter requires source-tree
    # picoquic (-DMOQ_PICOQUIC_SOURCE_DIR=...); the installed CONFIG-package
    # mode cannot satisfy it.
    if(NOT MOQ_PICOQUIC_SOURCE_DIR)
        message(FATAL_ERROR
            "MOQ_BUILD_PICO_WT_MANAGED requires source-tree picoquic: the "
            "managed drain predicate reads picoquic private stream state "
            "(picoquic_internal.h), which the installed picoquic package does "
            "not provide. Reconfigure with -DMOQ_PICOQUIC_SOURCE_DIR=/path/to/picoquic.")
    endif()
    target_include_directories(moq-adapter-pico-wt-managed PRIVATE
        "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
    # adapter-picoquic is PUBLIC: the managed client now installs the default
    # certificate verifier (moq_picoquic_set_cert_verifier from
    # <moq/picoquic_verify.h>) itself, so the symbol + its public header must
    # reach standalone managed consumers (the lib is static here, so the
    # dependency cannot be hidden behind the .so boundary).
    target_link_libraries(moq-adapter-pico-wt-managed
        PUBLIC  moq::adapter-pico-wt moq::adapter-picoquic Threads::Threads
        PRIVATE ${_PICOHTTP} ${_PICO_CORE})
    # Export public symbols past C_VISIBILITY_PRESET hidden (MOQ_API).
    target_compile_definitions(moq-adapter-pico-wt-managed PRIVATE
        MOQ_BUILDING)
    set_target_properties(moq-adapter-pico-wt-managed PROPERTIES
        C_VISIBILITY_PRESET hidden
        OUTPUT_NAME moq5-adapter-pico-wt-managed)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(moq-adapter-pico-wt-managed PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    elseif(MSVC)
        target_compile_options(moq-adapter-pico-wt-managed PRIVATE $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:/WX>)
    endif()

    if(MOQ_BUILD_TESTS AND NOT WIN32)
        # The same typed host model selects the actual WT managed source.
        # Link attach adapters only, avoiding a second managed facade copy.
        add_executable(test_pico_wt_windows_model
            ../picoquic/tests/test_threaded_windows_model.c)
        target_include_directories(test_pico_wt_windows_model PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/../picoquic/tests/support/win32
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_compile_definitions(test_pico_wt_windows_model PRIVATE
            MOQ_BUILDING MOQ_TEST_WIN32_FAKES MOQ_TEST_WT_MANAGED_MODEL)
        target_link_libraries(test_pico_wt_windows_model PRIVATE
            moq::adapter-pico-wt moq::adapter-picoquic Threads::Threads)
        set_target_properties(test_pico_wt_windows_model PROPERTIES
            C_STANDARD 11 C_STANDARD_REQUIRED ON)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_windows_model PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        foreach(_win_row IN ITEMS wait public-clock public-shim public-native
                public-infinite public-controls stop-clock stop-shim
                stop-native stop-controls)
            add_test(NAME pico_wt_windows_${_win_row}_model
                COMMAND test_pico_wt_windows_model ${_win_row})
            set_tests_properties(pico_wt_windows_${_win_row}_model
                PROPERTIES TIMEOUT 30)
        endforeach()

        # wait() and stop() with more than one caller: one activity mark
        # releases every blocked wait, and a concurrent stop waits for the
        # teardown. Compiles the managed source itself (its condition waits
        # counted) over a bare facade: no socket or thread is started.
        add_executable(test_pico_wt_managed_stop_wait
            tests/test_pico_wt_managed_stop_wait.c)
        target_compile_definitions(test_pico_wt_managed_stop_wait PRIVATE
            MOQ_BUILDING)
        target_link_libraries(test_pico_wt_managed_stop_wait PRIVATE
            moq::adapter-pico-wt moq::adapter-picoquic Threads::Threads)
        set_target_properties(test_pico_wt_managed_stop_wait PROPERTIES
            C_STANDARD 11 C_STANDARD_REQUIRED ON)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_stop_wait PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_stop_wait
            COMMAND test_pico_wt_managed_stop_wait)
        set_tests_properties(pico_wt_managed_stop_wait PROPERTIES
            TIMEOUT 60 LABELS "pico_wt;managed")

        # Actual managed startup with typed provider-thread replacements.
        # Real pthreads exercise ownership; no socket is opened. Provider
        # configuration and cleanup still use the selected implementation.
        if(EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem" AND
           EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            add_executable(test_pico_wt_managed_startup
                tests/test_pico_wt_managed_startup.c)
            target_compile_definitions(test_pico_wt_managed_startup PRIVATE
                MOQ_BUILDING)
            target_link_libraries(test_pico_wt_managed_startup PRIVATE
                moq::adapter-pico-wt moq::adapter-picoquic Threads::Threads)
            set_target_properties(test_pico_wt_managed_startup PROPERTIES
                C_STANDARD 11 C_STANDARD_REQUIRED ON)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_pico_wt_managed_startup PRIVATE
                    -Wall -Wextra -Wpedantic
                    $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            foreach(_startup_row IN ITEMS ready ready-exit ready-during-wait
                    failure retry late-ready clock-failure ready-clock-failure
                    wait-error race)
                add_test(NAME pico_wt_managed_startup_${_startup_row}
                    COMMAND test_pico_wt_managed_startup ${_startup_row}
                        "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                        "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
                set_tests_properties(pico_wt_managed_startup_${_startup_row}
                    PROPERTIES TIMEOUT 15 LABELS "pico_wt;managed")
            endforeach()
        endif()
    endif()

    # Test-internals build of the managed facade: the same source with its
    # MOQ_PICO_WT_TESTING seams (stage hook, drain facts), never installed or
    # exported. A test that drives the facade through the service tier links
    # this in place of moq::adapter-pico-wt-managed.
    if(MOQ_BUILD_TESTS)
        add_library(moq-adapter-pico-wt-managed-test-internals STATIC
            pico_wt_managed.c)
        target_include_directories(moq-adapter-pico-wt-managed-test-internals
            PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
            PRIVATE ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/tests
                    "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(moq-adapter-pico-wt-managed-test-internals
            PUBLIC  moq::adapter-pico-wt moq::adapter-picoquic
            PRIVATE $<BUILD_INTERFACE:${_PICOHTTP}> ${_PICO_CORE}
                    Threads::Threads)
        target_compile_definitions(moq-adapter-pico-wt-managed-test-internals
            PRIVATE MOQ_PICO_WT_TESTING)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(moq-adapter-pico-wt-managed-test-internals PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
    endif()

    # -- Build-tree package target --------------------------------------
    # Build-tree imported target so `find_package(libmoq5 COMPONENTS
    # adapter-pico-wt-managed)` works against ${PROJECT_BINARY_DIR},
    # mirroring the pico WT attach + picoquic-threaded patterns. The link
    # interface is moq::adapter-pico-wt + moq::adapter-picoquic (the managed
    # client installs the default cert verifier from the base picoquic adapter)
    # + Threads; moq::core and PicoQUIC's selected TLS provider arrive
    # transitively through those. libmoq5Config loads moq::adapter-picoquic
    # alongside the attach adapter before this file so both references resolve.
    moq_export_component(moq-adapter-pico-wt-managed
        adapter-pico-wt-managed libmoq5PicoWtManagedTargets)

    # -- Install ----------------------------------------------------------
    # The managed header is excluded from the unconditional adapter
    # directory install (above) and installed explicitly here, so it ships
    # only when the managed lib is built — mirroring picoquic_threaded.h.
    install(FILES include/moq/pico_wt_managed.h
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/moq)


    # pkg-config: Requires libmoq5-pico-wt (installed above), which pulls
    # in the full PicoQUIC/picotls/provider chain, so a consumer needs only
    # `pkg-config --cflags --libs libmoq5-pico-wt-managed`.
    configure_file(
        ${CMAKE_CURRENT_SOURCE_DIR}/cmake/libmoq5-pico-wt-managed.pc.in
        ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-pico-wt-managed.pc
        @ONLY)
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/libmoq5-pico-wt-managed.pc
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)

    # Symbol-policy: covered by the same compile-flag mechanism as the
    # already-installed attach adapter (C_VISIBILITY_PRESET hidden +
    # MOQ_API + MOQ_BUILDING). Validate exports on a shared object:
    # static-lib nm cannot validate visibility because hidden symbols
    # remain global in the static symbol table. The Linux shared shipping
    # CI build separately rejects unresolved cross-library references.

    # Build-tree consumer test: a throwaway downstream project that
    # resolves the managed facade via find_package(libmoq5 COMPONENTS
    # adapter-pico-wt-managed) against the build tree, includes ONLY
    # <moq/pico_wt_managed.h>, and links ONLY
    # moq::adapter-pico-wt-managed. Compile/link/run smoke — no network,
    # no certs. Mirrors pico_wt_adapter_consumer.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR)
        set(_picowtm_consumer_src
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer-managed")
        set(_picowtm_consumer_bld
            "${CMAKE_CURRENT_BINARY_DIR}/consumer-managed-test-build")
        if(MOQ_BUILD_PACKAGE_EXPORTS)
        add_test(NAME pico_wt_managed_consumer
            COMMAND ${CMAKE_COMMAND} -E env bash -c
                "set -e; \
                 '${CMAKE_COMMAND}' -E rm -rf '${_picowtm_consumer_bld}'; \
                 '${CMAKE_COMMAND}' -C '${_picowt_abi_context}' \
                     -C '${_picowt_openssl_context}' -S '${_picowtm_consumer_src}' \
                     -B '${_picowtm_consumer_bld}' \
                     -DCMAKE_PREFIX_PATH='${PROJECT_BINARY_DIR}' \
                     -DCMAKE_C_COMPILER='${CMAKE_C_COMPILER}' \
                     -DCMAKE_C_FLAGS='${CMAKE_C_FLAGS}' \
                     -DCMAKE_EXE_LINKER_FLAGS='${CMAKE_EXE_LINKER_FLAGS}' \
                     -DCMAKE_BUILD_TYPE='${CMAKE_BUILD_TYPE}' && \
                 '${CMAKE_COMMAND}' --build '${_picowtm_consumer_bld}' && \
                 '${_picowtm_consumer_bld}/moq_pico_wt_managed_consumer_test'")
        set_tests_properties(pico_wt_managed_consumer PROPERTIES TIMEOUT 180)
        include("${PROJECT_SOURCE_DIR}/tests/cmake/RejectConsumerWarnings.cmake")
        moq_test_reject_consumer_warnings(pico_wt_managed_consumer)
        endif()

        # Install-tree managed consumer: installs a BUILD_HTTP picoquic +
        # libmoq to a temp prefix and builds the managed consumer against
        # THAT prefix (installed picoquic, no source dir). Asserts the
        # installed manifest (pico_wt.h + pico_wt_managed.h present;
        # internal headers absent). Guards the managed install promotion.
        set(_picowtm_openssl_root "")
        if(OPENSSL_SSL_LIBRARY)
            get_filename_component(_om "${OPENSSL_SSL_LIBRARY}" DIRECTORY)
            get_filename_component(_picowtm_openssl_root "${_om}" DIRECTORY)
        endif()
        include("${PROJECT_SOURCE_DIR}/tests/cmake/PicoquicInstallStaging.cmake")
        moq_picoquic_install_staging(_picowtm_install_staging)
        if(MOQ_BUILD_PACKAGE_EXPORTS)
        add_test(NAME pico_wt_managed_install_consumer
            COMMAND ${CMAKE_COMMAND} -E env ${_picowt_nested_cxx_env} bash
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_install_consumer_managed.sh"
                "${CMAKE_COMMAND}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer-managed"
                "${PROJECT_BINARY_DIR}"
                "${MOQ_PICOQUIC_SOURCE_DIR}"
                "${MOQ_PICOTLS_PREFIX}"
                "${CMAKE_C_COMPILER}"
                "${CMAKE_C_FLAGS}"
                "${CMAKE_EXE_LINKER_FLAGS}"
                "${CMAKE_BUILD_TYPE}"
                "${_picowtm_openssl_root}"
                "${CMAKE_CURRENT_BINARY_DIR}/install-consumer-managed-work"
                "${_picowtm_install_staging}"
                "${CMAKE_INSTALL_INCLUDEDIR}"
                "${_picowt_abi_context}")
        set_tests_properties(pico_wt_managed_install_consumer
            PROPERTIES TIMEOUT 600 RUN_SERIAL TRUE)
        endif()

        # pkg-config consumer (managed): a plain C program built with only
        # `pkg-config --cflags --libs libmoq5-pico-wt-managed` — exercises
        # the Requires: libmoq5-pico-wt chain end to end.
        find_program(PKG_CONFIG_EXECUTABLE pkg-config)
        if(PKG_CONFIG_EXECUTABLE)
            add_test(NAME pico_wt_managed_pkgconfig_consumer
                COMMAND ${CMAKE_COMMAND} -E env ${_picowt_nested_cxx_env} bash
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_pkgconfig_consumer.sh"
                    "${CMAKE_COMMAND}"
                    "libmoq5-pico-wt-managed"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer-managed/main.c"
                    "${PROJECT_BINARY_DIR}"
                    "${MOQ_PICOQUIC_SOURCE_DIR}"
                    "${MOQ_PICOTLS_PREFIX}"
                    "${CMAKE_C_COMPILER}"
                    "${CMAKE_C_FLAGS}"
                    "${CMAKE_EXE_LINKER_FLAGS}"
                    "${CMAKE_BUILD_TYPE}"
                    "${_picowtm_openssl_root}"
                    "${CMAKE_CURRENT_BINARY_DIR}/pkgconfig-managed-consumer-work"
                    "${CMAKE_INSTALL_LIBDIR}"
                    "${_picowt_abi_context}")
            set_tests_properties(pico_wt_managed_pkgconfig_consumer
                PROPERTIES TIMEOUT 600)
        endif()

        # Verifier cross-link consumer (CMake): a WT managed consumer that
        # ALSO calls moq_picoquic_set_cert_verifier (<moq/picoquic_verify.h>)
        # directly. The managed component now carries adapter-picoquic
        # transitively, so requesting BOTH is redundant — this proves that the
        # explicit cross-link still resolves + links from the build tree.
        # Compile/link/run smoke — no network, no certs.
        set(_picowtmv_consumer_src
            "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer-managed-verify")
        set(_picowtmv_consumer_bld
            "${CMAKE_CURRENT_BINARY_DIR}/consumer-managed-verify-test-build")
        if(MOQ_BUILD_PACKAGE_EXPORTS)
        add_test(NAME pico_wt_managed_verify_consumer
            COMMAND ${CMAKE_COMMAND} -E env bash -c
                "set -e; \
                 '${CMAKE_COMMAND}' -E rm -rf '${_picowtmv_consumer_bld}'; \
                 '${CMAKE_COMMAND}' -C '${_picowt_abi_context}' \
                     -C '${_picowt_openssl_context}' -S '${_picowtmv_consumer_src}' \
                     -B '${_picowtmv_consumer_bld}' \
                     -DCMAKE_PREFIX_PATH='${PROJECT_BINARY_DIR}' \
                     -DCMAKE_C_COMPILER='${CMAKE_C_COMPILER}' \
                     -DCMAKE_C_FLAGS='${CMAKE_C_FLAGS}' \
                     -DCMAKE_EXE_LINKER_FLAGS='${CMAKE_EXE_LINKER_FLAGS}' \
                     -DCMAKE_BUILD_TYPE='${CMAKE_BUILD_TYPE}' && \
                 '${CMAKE_COMMAND}' --build '${_picowtmv_consumer_bld}' && \
                 '${_picowtmv_consumer_bld}/moq_pico_wt_managed_verify_consumer_test'")
        set_tests_properties(pico_wt_managed_verify_consumer
            PROPERTIES TIMEOUT 180)
        include("${PROJECT_SOURCE_DIR}/tests/cmake/RejectConsumerWarnings.cmake")
        moq_test_reject_consumer_warnings(pico_wt_managed_verify_consumer)
        endif()

        # Verifier cross-link consumer (pkg-config): the Meson/autotools
        # path — `pkg-config --cflags --libs libmoq5-pico-wt-managed libmoq5`
        # (libmoq5 carries the verifier helper; managed first so it precedes
        # its dependency in the static link line). Temp-prefix install.
        if(PKG_CONFIG_EXECUTABLE)
            add_test(NAME pico_wt_managed_verify_pkgconfig_consumer
                COMMAND ${CMAKE_COMMAND} -E env ${_picowt_nested_cxx_env} bash
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/run_pkgconfig_consumer.sh"
                    "${CMAKE_COMMAND}"
                    "libmoq5-pico-wt-managed libmoq5"
                    "${CMAKE_CURRENT_SOURCE_DIR}/tests/consumer-managed-verify/main.c"
                    "${PROJECT_BINARY_DIR}"
                    "${MOQ_PICOQUIC_SOURCE_DIR}"
                    "${MOQ_PICOTLS_PREFIX}"
                    "${CMAKE_C_COMPILER}"
                    "${CMAKE_C_FLAGS}"
                    "${CMAKE_EXE_LINKER_FLAGS}"
                    "${CMAKE_BUILD_TYPE}"
                    "${_picowtm_openssl_root}"
                    "${CMAKE_CURRENT_BINARY_DIR}/pkgconfig-managed-verify-consumer-work"
                    "${CMAKE_INSTALL_LIBDIR}"
                    "${_picowt_abi_context}")
            set_tests_properties(pico_wt_managed_verify_pkgconfig_consumer
                PROPERTIES TIMEOUT 600)
        endif()
    endif()

    # Keepalive arming oracle for the managed WT client and accepted-server
    # paths. White-box: drives the MOQ_PICO_WT_TESTING keepalive seam to prove
    # keep_alive_interval_ms is applied with the converted microsecond interval,
    # and that a short struct_size never reads the appended field. The client
    # arm uses no relay or wall-clock idle timeout; the optional server arm uses
    # local loopback only when picoquic's test certs are present.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR)
        add_executable(test_pico_wt_managed_keepalive
            tests/test_pico_wt_managed_keepalive.c
            pico_wt_managed.c)
        target_compile_definitions(test_pico_wt_managed_keepalive PRIVATE
            MOQ_PICO_WT_TESTING)
        target_include_directories(test_pico_wt_managed_keepalive PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(test_pico_wt_managed_keepalive PRIVATE
            moq::adapter-pico-wt-managed)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_keepalive PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_keepalive
            COMMAND test_pico_wt_managed_keepalive)
        set_tests_properties(pico_wt_managed_keepalive PROPERTIES
            TIMEOUT 30 LABELS "pico_wt;managed")
        if(EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem" AND
           EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            add_test(NAME pico_wt_managed_keepalive_server
                COMMAND test_pico_wt_managed_keepalive --server
                    "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(pico_wt_managed_keepalive_server PROPERTIES
                TIMEOUT 30 LABELS "network;pico_wt;managed")
        endif()
    endif()

    # The managed drain holds while the session retains reliable lifecycle
    # output: a draft-18 rejection that reaches a client whose event queue is
    # full. White-box: drives the MOQ_PICO_WT_TESTING stage hook and drain
    # facts over local loopback.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem" AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        add_executable(test_pico_wt_managed_drain_retained
            tests/test_pico_wt_managed_drain_retained.c
            pico_wt_managed.c)
        target_compile_definitions(test_pico_wt_managed_drain_retained PRIVATE
            MOQ_PICO_WT_TESTING)
        target_include_directories(test_pico_wt_managed_drain_retained PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(test_pico_wt_managed_drain_retained PRIVATE
            moq::adapter-pico-wt-managed Threads::Threads)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_drain_retained PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_drain_retained
            COMMAND test_pico_wt_managed_drain_retained
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_drain_retained PROPERTIES
            TIMEOUT 120 LABELS "network;pico_wt;managed")
        # Its server-port classification alone, against a held port and a
        # failing setup.
        add_test(NAME pico_wt_managed_drain_retained_port_control
            COMMAND test_pico_wt_managed_drain_retained --port-control
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_drain_retained_port_control
            PROPERTIES TIMEOUT 60 LABELS "network;pico_wt;managed")
        # Its own guards, against starts that unexpectedly succeed.
        add_test(NAME pico_wt_managed_drain_retained_port_guards
            COMMAND test_pico_wt_managed_drain_retained --port-guards
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_drain_retained_port_guards
            PROPERTIES TIMEOUT 60 LABELS "network;pico_wt;managed")
        # Those guards refuse a setup failure in place of an unexpected
        # start.
        add_test(NAME pico_wt_managed_drain_retained_port_guards_setup_failure
            COMMAND test_pico_wt_managed_drain_retained --port-guards-setup-failure
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_drain_retained_port_guards_setup_failure
            PROPERTIES TIMEOUT 60 LABELS "network;pico_wt;managed")
    endif()

    # A client whose name lookup takes longer than the handshake timeout still
    # connects: the timeout runs from the connection's start, not from before
    # the lookup. The test supplies its own slow getaddrinfo, so the facade
    # source is compiled in.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem" AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        add_executable(test_pico_wt_managed_slow_lookup
            tests/test_pico_wt_managed_slow_lookup.c
            pico_wt_managed.c)
        target_compile_definitions(test_pico_wt_managed_slow_lookup PRIVATE
            MOQ_PICO_WT_TESTING)
        target_include_directories(test_pico_wt_managed_slow_lookup PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(test_pico_wt_managed_slow_lookup PRIVATE
            moq::adapter-pico-wt-managed Threads::Threads)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_slow_lookup PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_slow_lookup
            COMMAND test_pico_wt_managed_slow_lookup
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_slow_lookup PROPERTIES
            TIMEOUT 60 LABELS "network;pico_wt;managed")
    endif()

    # Managed client pre-accept stream buffer: chunk order and FIN, the stream
    # and byte limits (WT_BUFFERED_STREAM_REJECTED), peer reset, early
    # datagrams, and a refused CONNECT (WT_SESSION_GONE). White-box: the
    # facade source is compiled in with MOQ_PICO_WT_TESTING; no network.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR AND TARGET picoquic-test)
        add_executable(test_pico_wt_managed_early_streams
            tests/test_pico_wt_managed_early_streams.c
            tests/pico_wt_harness.c)
        target_compile_definitions(test_pico_wt_managed_early_streams PRIVATE
            MOQ_PICO_WT_TESTING
            PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
        target_include_directories(test_pico_wt_managed_early_streams PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(test_pico_wt_managed_early_streams PRIVATE
            moq::adapter-pico-wt-managed picoquic-test)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_early_streams PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_early_streams
            COMMAND test_pico_wt_managed_early_streams)
        set_tests_properties(pico_wt_managed_early_streams PROPERTIES
            TIMEOUT 30 LABELS "pico_wt;managed")

        # The server's version for a WebTransport CONNECT, with and without a
        # WT-Available-Protocols offer, against each supported-list shape.
        # White-box: the facade's server path callback in the deterministic
        # simulation; no network.
        add_executable(test_pico_wt_managed_server_offer
            tests/test_pico_wt_managed_server_offer.c
            tests/pico_wt_harness.c)
        target_compile_definitions(test_pico_wt_managed_server_offer PRIVATE
            MOQ_PICO_WT_TESTING
            PICOQUIC_SOURCE_DIR="${MOQ_PICOQUIC_SOURCE_DIR}")
        target_include_directories(test_pico_wt_managed_server_offer PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}
            ${CMAKE_CURRENT_SOURCE_DIR}/tests
            "${MOQ_PICOQUIC_SOURCE_DIR}/picoquic")
        target_link_libraries(test_pico_wt_managed_server_offer PRIVATE
            moq::adapter-pico-wt-managed picoquic-test)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_server_offer PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_server_offer
            COMMAND test_pico_wt_managed_server_offer)
        set_tests_properties(pico_wt_managed_server_offer PROPERTIES
            TIMEOUT 30 LABELS "pico_wt;managed")
    endif()

    # Managed client test: drives the facade against the example
    # server (built by examples/pico_wt under MOQ_BUILD_EXAMPLES). Reuses the
    # example smoke driver. Labeled "network" so UDP-restricted
    # environments can exclude it.
    if(MOQ_BUILD_TESTS AND MOQ_PICOQUIC_SOURCE_DIR AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem" AND
       EXISTS "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        if(MOQ_BUILD_EXAMPLES)
            add_executable(test_pico_wt_managed_client
                tests/test_pico_wt_managed_client.c)
            target_link_libraries(test_pico_wt_managed_client
                PRIVATE moq::adapter-pico-wt-managed)
            if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
                target_compile_options(test_pico_wt_managed_client PRIVATE
                    -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
            endif()
            add_test(NAME pico_wt_managed_client
                COMMAND bash
                    "${PROJECT_SOURCE_DIR}/examples/pico_wt/run_smoke.sh"
                    "$<TARGET_FILE:moq_pico_wt_server>"
                    "$<TARGET_FILE:test_pico_wt_managed_client>"
                    "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem"
                    18450)
            set_tests_properties(pico_wt_managed_client PROPERTIES
                TIMEOUT 30
                LABELS "network;pico_wt;managed")
            # Its wait loop alone, against waits that return at once.
            add_test(NAME pico_wt_managed_client_early_wake
                COMMAND test_pico_wt_managed_client --early-wake-control)
            set_tests_properties(pico_wt_managed_client_early_wake PROPERTIES
                TIMEOUT 30 LABELS "pico_wt;managed")
        endif()

        # Managed server <-> managed client, both in-process, each on
        # its own network thread, over real loopback UDP.
        add_executable(test_pico_wt_managed_loopback
            tests/test_pico_wt_managed_loopback.c)
        target_link_libraries(test_pico_wt_managed_loopback
            PRIVATE moq::adapter-pico-wt-managed)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_loopback PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_loopback
            COMMAND test_pico_wt_managed_loopback
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_loopback PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # The client's PUBLISH_DONE wait reaches its session.
        add_test(NAME pico_wt_managed_done_wait
            COMMAND test_pico_wt_managed_loopback --mode done_wait
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_done_wait PROPERTIES
            TIMEOUT 60
            LABELS "network;pico_wt;managed")
        add_test(NAME pico_wt_managed_done_wait_floor
            COMMAND test_pico_wt_managed_loopback --mode done_wait_floor
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_done_wait_floor PROPERTIES
            TIMEOUT 60
            LABELS "network;pico_wt;managed")
        add_test(NAME pico_wt_managed_done_wait_old_layout
            COMMAND test_pico_wt_managed_loopback --mode done_wait_old_layout
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_done_wait_old_layout PROPERTIES
            TIMEOUT 60
            LABELS "network;pico_wt;managed")

        # Large-object delivery: a 256 KiB object over a WT subgroup stream
        # must arrive in full (exact length + byte pattern). Guards both the
        # large-stream send/receive path and the harness's real-elapsed-time
        # wait accounting for multi-RTT transfers.
        add_test(NAME pico_wt_managed_bigobj
            COMMAND test_pico_wt_managed_loopback --mode bigobj
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_bigobj PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Same large transfer, but with the receiver's advertised inbound
        # per-uni-stream window forced back to ~64 KiB: the 256 KiB object spans
        # many flow-control windows, so it only completes if the publisher
        # resumes sending after each peer MAX_STREAM_DATA. Proves send resumption
        # is independent of teardown timing.
        add_test(NAME pico_wt_managed_bigobj_smallwin
            COMMAND test_pico_wt_managed_loopback --mode bigobj_smallwin
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_bigobj_smallwin PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Graceful drain: publish 256 KiB under a forced ~64 KiB window, poll the
        # drain predicate until the publisher's transport reports flushed, and
        # prove full delivery at that point (backs moq_endpoint_drain).
        add_test(NAME pico_wt_managed_bigobj_drain
            COMMAND test_pico_wt_managed_loopback --mode bigobj_drain
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_bigobj_drain PROPERTIES
            TIMEOUT 90
            LABELS "network;pico_wt;managed")

        # Namespace registration over WT: the client registers a namespace
        # (moq_session_publish_namespace) after setup, the server observes
        # NAMESPACE_PUBLISHED with the exact parts and accepts, the client
        # observes NAMESPACE_ACCEPTED, then subscribes and gets the object.
        # Guards the relay-shaped announce -> register -> subscribe flow.
        add_test(NAME pico_wt_managed_announce
            COMMAND test_pico_wt_managed_loopback --mode announce
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_announce PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Same registration flow at draft-18 (both sides offer moqt-18): the
        # registration rides a request bidi that can be delivered before the
        # peer's SETUP over real UDP (QUIC has no cross-stream ordering) — the
        # session must buffer it until establishment (§3.3), not hard-fail.
        add_test(NAME pico_wt_managed_announce_18
            COMMAND test_pico_wt_managed_loopback --mode announce_18
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_announce_18 PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # draft-18 announce -> accept -> withdraw (publish_namespace_done) over
        # real WT. The withdrawal aborts the request bidi; the peer must still
        # see NAMESPACE_DONE, neither side goes fatal, and the subscription's
        # object still arrives. Genuinely-negotiated peers (RESET_STREAM_AT).
        add_test(NAME pico_wt_managed_announce_done_18
            COMMAND test_pico_wt_managed_loopback --mode announce_done_18
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_announce_done_18 PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # SETUP authorization tokens through the managed facade: refusal of a
        # set the send arena cannot hold, whole delivery on both drafts, and a
        # SETUP that cannot be queued ending as a failed connection.
        add_executable(test_pico_wt_managed_tokens
            tests/test_pico_wt_managed_tokens.c)
        target_link_libraries(test_pico_wt_managed_tokens
            PRIVATE moq::adapter-pico-wt-managed)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_tokens PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_tokens
            COMMAND test_pico_wt_managed_tokens
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_tokens PROPERTIES
            TIMEOUT 60
            LABELS "network;pico_wt;managed")

        # A managed client publishes object datagrams to a managed server that
        # subscribed to it. The client wraps h3zero's connection callback with
        # its own context, so the datagram send path must use the endpoint's own
        # h3zero context. Both drafts.
        foreach(_dg_mode datagram datagram_18)
            add_test(NAME pico_wt_managed_${_dg_mode}
                COMMAND test_pico_wt_managed_loopback --mode ${_dg_mode}
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(pico_wt_managed_${_dg_mode} PROPERTIES
                TIMEOUT 30
                LABELS "network;pico_wt;managed")
        endforeach()

        # Same withdrawal against a relay that omits the reset_stream_at
        # transport parameter (imquic/moqx). The client synthesizes the TP to
        # unblock CONNECT, so the abort must downgrade to a plain RESET_STREAM;
        # a RESET_STREAM_AT would be rejected by this no-rsa picoquic server and
        # tear the WT session down. Seeing NAMESPACE_DONE proves the downgrade.
        add_test(NAME pico_wt_managed_announce_done_no_rsa
            COMMAND test_pico_wt_managed_loopback --mode announce_done_no_rsa
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_announce_done_no_rsa PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Plain subscribe + object at draft-18 through the managed pair over
        # real UDP — the d18 request bidi data plane (the sim covers the
        # deterministic ordering; this covers the real-network arrival race).
        add_test(NAME pico_wt_managed_loopback_18
            COMMAND test_pico_wt_managed_loopback --mode loopback_18
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_loopback_18 PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Draft-22 through the managed pair over real UDP: both facades bind
        # their sessions to the WebTransport session before starting them;
        # a client offering {22, 18, 16} falls back to 18 and to 16 when the
        # server supports only those.
        # Without picoquic's stream terminal contract the same rows check
        # that a draft-22 offer is refused at create.
        foreach(_m22 loopback_22 nego_22_18 nego_22_16)
            add_test(NAME pico_wt_managed_${_m22}
                COMMAND test_pico_wt_managed_loopback --mode ${_m22}
                    --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                    --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
            set_tests_properties(pico_wt_managed_${_m22} PROPERTIES
                TIMEOUT 30
                LABELS "network;pico_wt;managed;d22")
        endforeach()

        # WT_ALPN_ERROR wire obligation (draft-ietf-webtrans-http3-15 3.3):
        # the server echoes no WT-Protocol on a successful CONNECT and the
        # client requires exact draft-18, so the client must close the
        # WebTransport session with 0x0817b3dd. The oracle is the SERVER's
        # observed peer close code -- it proves A close with that code, not
        # exact multiplicity (the bridge stops counting once terminal); the
        # lab JS oracle owns exact multiplicity.
        add_test(NAME pico_wt_managed_alpn_close_18
            COMMAND test_pico_wt_managed_loopback --mode alpn_close_18
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_alpn_close_18 PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Callback-ownership lifecycle: the WT control stream's context must be
        # the ADAPTER (so adapter teardown can clear it) and must be CLEARED
        # after detach. Recompiles the managed + adapter sources to reach the
        # private MOQ_PICO_WT_TESTING seam; nothing is exported.
        add_executable(test_pico_wt_ownership
            tests/test_pico_wt_ownership.c
            pico_wt_managed.c
            pico_wt_adapter.c
            pico_wt_endpoint.c
            ../common/moq_pq_send_queue.c
        )
        target_compile_definitions(test_pico_wt_ownership PRIVATE MOQ_PICO_WT_TESTING)
        target_include_directories(test_pico_wt_ownership PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        target_link_libraries(test_pico_wt_ownership PRIVATE moq::adapter-pico-wt-managed)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_ownership PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        # Session-terminal arbitration through the managed facade: a control
        # reset, close capsule and connection loss scripted from one side's
        # network thread, for client and server receivers on both drafts.
        add_executable(test_pico_wt_managed_arbitration
            tests/test_pico_wt_managed_arbitration.c
            pico_wt_managed.c
            pico_wt_adapter.c
            pico_wt_endpoint.c
            ../common/moq_pq_send_queue.c
        )
        target_compile_definitions(test_pico_wt_managed_arbitration PRIVATE
            MOQ_PICO_WT_TESTING MOQ_PICO_WT_TEST_QUIC_LOST)
        target_include_directories(test_pico_wt_managed_arbitration PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        target_link_libraries(test_pico_wt_managed_arbitration PRIVATE
            moq::adapter-pico-wt-managed)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_arbitration PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_arbitration
            COMMAND test_pico_wt_managed_arbitration
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_arbitration PROPERTIES
            TIMEOUT 120 LABELS "network;pico_wt;managed")

        add_test(NAME pico_wt_ownership
            COMMAND test_pico_wt_ownership
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_ownership PROPERTIES
            TIMEOUT 60 LABELS "network;pico_wt;managed")

        # WT protocol-token negotiation through the managed pair: the
        # d16-only server selects from the client's {18, 16} offer, and a
        # no-overlap offer is a deterministic refusal.
        add_test(NAME pico_wt_managed_nego
            COMMAND test_pico_wt_managed_loopback --mode nego
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_nego PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")
        add_test(NAME pico_wt_managed_nego_refuse
            COMMAND test_pico_wt_managed_loopback --mode nego_refuse
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_nego_refuse PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Legacy no-subprotocol fallback: a server that echoes no WT-Protocol
        # (moxygen-style) lets a client offering {18, 16} fall back to
        # draft-16; an EXACT draft-18 offer with no draft-16 stays fatal
        # (never a silent 18 -> 16 downgrade).
        add_test(NAME pico_wt_managed_nego_legacy
            COMMAND test_pico_wt_managed_loopback --mode nego_legacy
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_nego_legacy PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")
        add_test(NAME pico_wt_managed_nego_legacy_18
            COMMAND test_pico_wt_managed_loopback --mode nego_legacy_18
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_nego_legacy_18 PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # A client that sends no WT-Available-Protocols offer: a server whose
        # list names moqt-16 serves it at draft-16; one whose list does not
        # refuses the CONNECT.
        add_test(NAME pico_wt_managed_no_offer
            COMMAND test_pico_wt_managed_loopback --mode no_offer
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_no_offer PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")
        add_test(NAME pico_wt_managed_no_offer_refused
            COMMAND test_pico_wt_managed_loopback --mode no_offer_refused
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_no_offer_refused PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # A peer that omits the reset_stream_at transport parameter
        # (e.g. moqx) must still establish the WT session with the DEFAULT client
        # (no allow-missing flag) and deliver media.
        add_test(NAME pico_wt_managed_no_reset_stream_at
            COMMAND test_pico_wt_managed_loopback --mode no_reset_stream_at
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_no_reset_stream_at PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # One-connection semantics: a second WT CONNECT is refused.
        add_test(NAME pico_wt_managed_refuse
            COMMAND test_pico_wt_managed_loopback --mode refuse
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_refuse PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Clean-close terminal semantics: client GOAWAY → drain →
        # CLOSE_SESSION makes wait()/wake() terminal (is_closed, not fatal).
        add_test(NAME pico_wt_managed_close
            COMMAND test_pico_wt_managed_loopback --mode close
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_close PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Stop-close terminal semantics: app-thread stop() must send a bounded
        # QUIC CONNECTION_CLOSE before the client packet loop exits, so the
        # server observes a clean close promptly rather than retaining a ghost
        # WT session until idle timeout.
        add_test(NAME pico_wt_managed_stop_close
            COMMAND test_pico_wt_managed_loopback --mode stop_close
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_stop_close PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Pump-exit close terminal semantics: on_pump returning nonzero must
        # take the same bounded local CONNECTION_CLOSE path as app-thread
        # stop(), so callback-requested loop termination is not an abrupt peer
        # ghost-session path.
        add_test(NAME pico_wt_managed_pump_exit_close
            COMMAND test_pico_wt_managed_loopback --mode pump_exit_close
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_pump_exit_close PROPERTIES
            TIMEOUT 30
            LABELS "network;pico_wt;managed")

        # Edge cases: config validation, NULL safety, connect failure,
        # the CONNECT :authority (URI authority, independent of the SNI),
        # cert-verification failure, stop/wake/wait lifecycle, and
        # stop-from-on_pump rejection.
        # Compiled from the facade sources with MOQ_PICO_WT_TESTING, so the
        # CONNECT-preparation row can observe the deferred CONNECT's outcome
        # through the private test seam.
        add_executable(test_pico_wt_managed_edges
            tests/test_pico_wt_managed_edges.c
            pico_wt_managed.c
            pico_wt_adapter.c
            pico_wt_endpoint.c
            ../common/moq_pq_send_queue.c)
        target_compile_definitions(test_pico_wt_managed_edges PRIVATE
            MOQ_PICO_WT_TESTING)
        target_include_directories(test_pico_wt_managed_edges PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        # Also links adapter-picoquic for moq_picoquic_set_cert_verifier
        # (<moq/picoquic_verify.h>) — exercises the documented cross-link
        # that pico WT managed consumers use for the verifier helper.
        target_link_libraries(test_pico_wt_managed_edges
            PRIVATE moq::adapter-pico-wt-managed moq::adapter-picoquic)
        # The cert-failure test installs a picotls verify callback.
        if(PTLS_INCLUDE_DIR)
            target_include_directories(test_pico_wt_managed_edges
                PRIVATE ${PTLS_INCLUDE_DIR})
        endif()
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_edges PRIVATE
                -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_edges
            COMMAND test_pico_wt_managed_edges
                --cert "${MOQ_PICOQUIC_SOURCE_DIR}/certs/cert.pem"
                --key  "${MOQ_PICOQUIC_SOURCE_DIR}/certs/key.pem")
        set_tests_properties(pico_wt_managed_edges PROPERTIES
            TIMEOUT 60
            LABELS "network;pico_wt;managed")

        # cfg init contract + whole-block field test: the pointer init stamps
        # only the frozen v0 prefix; the sized init honors an explicit
        # (possibly partial) size. Built normally;
        # the canonical ASan configuration instruments it too.
        add_executable(test_pico_wt_managed_cfg_abi
            tests/test_pico_wt_managed_cfg_abi.c)
        target_link_libraries(test_pico_wt_managed_cfg_abi
            PRIVATE moq::adapter-pico-wt-managed moq::adapter-picoquic)
        if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(test_pico_wt_managed_cfg_abi PRIVATE
                -Wall -Wextra -Wpedantic
                $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
        endif()
        add_test(NAME pico_wt_managed_cfg_abi
            COMMAND test_pico_wt_managed_cfg_abi)
        set_tests_properties(pico_wt_managed_cfg_abi PROPERTIES TIMEOUT 30)
    endif()
endif()
