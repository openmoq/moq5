include("${PROJECT_SOURCE_DIR}/cmake/MoqComponentExports.cmake")

# moq-adapter-mvfst: mvfst QUIC transport adapter for libmoq.
#
# Optional. Requires MOQ_BUILD_ADAPTER_MVFST=ON and an installed
# mvfst (with fizz, folly). C++ is enabled only for this path;
# the rest of libmoq stays C-only.

enable_language(CXX)

# -- Dependency prefix resolution -----------------------------------
# These cache vars live here, not in the root CMakeLists.txt, because
# they are only relevant when building the mvfst adapter.

set(MOQ_MVFST_PREFIX "" CACHE PATH "Install prefix for mvfst")
set(MOQ_FIZZ_PREFIX  "" CACHE PATH "Install prefix for fizz")
set(MOQ_FOLLY_PREFIX "" CACHE PATH "Install prefix for folly")
set(MOQ_MVFST_SOURCE_DIR "" CACHE PATH
    "mvfst source tree (provides cmake/FindSodium.cmake)")

foreach(_pfx MOQ_MVFST_PREFIX MOQ_FIZZ_PREFIX MOQ_FOLLY_PREFIX)
    if(NOT "${${_pfx}}" STREQUAL "")
        list(APPEND CMAKE_PREFIX_PATH "${${_pfx}}")
    endif()
endforeach()

# -- FindSodium.cmake -----------------------------------------------
# fizz calls find_dependency(Sodium), but libsodium has no CMake
# config files — it needs a FindSodium.cmake module. If the caller
# provides MOQ_MVFST_SOURCE_DIR, prefer its copy; otherwise fall
# back to the CC0-licensed vendored copy in our cmake/ directory.
if(MOQ_MVFST_SOURCE_DIR)
    list(APPEND CMAKE_MODULE_PATH "${MOQ_MVFST_SOURCE_DIR}/cmake")
endif()
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
include(MoqMvfstBoostIcu)

# -- Resolve mvfst --------------------------------------------------

# fmt BEFORE mvfst: folly's package config references fmt::fmt but does not
# find it itself, so find_package(mvfst) -> find_dependency(folly) fails with
# "imported targets are referenced, but are missing: fmt::fmt" unless the
# target already exists (seen with a moxygen getdeps-built prefix).
# mvfst's static folly/mvfst archives also carry unresolved fmt references
# (libfolly.a(json.cpp.o), libmvfst.a(QuicException.cpp.o)), so fmt::fmt must
# be in the adapter's exported link interface: a consumer naming only
# moq::adapter-mvfst links without adding fmt directly -- it cannot rely on
# Folly's package config happening to discover fmt on the consumer side.
find_package(fmt CONFIG REQUIRED)
find_package(mvfst CONFIG REQUIRED)
moq_mvfst_patch_boost_icu_link_directories()

# -- Adapter library ------------------------------------------------

add_library(moq-adapter-mvfst
    src/mvfst_adapter.cpp
    src/mvfst_endpoint_ops.cpp
)

add_library(moq::adapter-mvfst ALIAS moq-adapter-mvfst)

target_include_directories(moq-adapter-mvfst
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

# Preserve the package's existing mvfst usage and link-only fmt closure on the
# real target. No packaging-only stand-in becomes a public exported target.
target_link_libraries(moq-adapter-mvfst
    PUBLIC moq::core mvfst::mvfst "$<LINK_ONLY:fmt::fmt>")

target_compile_features(moq-adapter-mvfst PUBLIC cxx_std_17)

set_target_properties(moq-adapter-mvfst PROPERTIES
    CXX_VISIBILITY_PRESET hidden
    OUTPUT_NAME moq5-adapter-mvfst
    EXPORT_NAME adapter-mvfst
)

target_compile_definitions(moq-adapter-mvfst PRIVATE MOQ_BUILDING)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    target_compile_options(moq-adapter-mvfst PRIVATE
        -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror> -Wno-unused-parameter)
endif()

# -- Install (separate from core libmoq5Targets) ---------------------

install(DIRECTORY include/moq
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")

# Install vendored FindSodium.cmake beside the package config files
# so install-tree consumers can find it.
if(MOQ_BUILD_PACKAGE_EXPORTS)
    install(FILES cmake/FindSodium.cmake
                  cmake/MoqMvfstBoostIcu.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5)
endif()

# Optional component, separate from the core export set.
moq_export_component(moq-adapter-mvfst adapter-mvfst libmoq5AdapterMvfstTargets)

# -- Smoke tests ----------------------------------------------------

if(MOQ_BUILD_TESTS)
    add_executable(test_mvfst_c_smoke tests/test_c_smoke.c)
    target_link_libraries(test_mvfst_c_smoke PRIVATE moq::adapter-mvfst)
    add_test(NAME mvfst_c_smoke COMMAND test_mvfst_c_smoke)

    add_executable(test_mvfst_cxx_smoke tests/test_cxx_smoke.cpp)
    target_link_libraries(test_mvfst_cxx_smoke PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_cxx_smoke COMMAND test_mvfst_cxx_smoke)

    # Close provenance on the control stream: the attach adapter's real
    # callbacks driven in mvfst's own order over mvfst's MockQuicSocket (with a
    # real observer container), and refusal of a socket without one. Needs
    # googletest's gmock, which the mock is written against. Without it the
    # test is not built, and says so at configure time.
    find_package(GTest CONFIG QUIET)
    if(TARGET GTest::gmock)
        add_executable(test_mvfst_close_provenance tests/test_close_provenance.cpp)
        target_link_libraries(test_mvfst_close_provenance PRIVATE
            moq::adapter-mvfst mvfst::mvfst GTest::gmock)
        add_test(NAME mvfst_close_provenance COMMAND test_mvfst_close_provenance)
        set_tests_properties(mvfst_close_provenance PROPERTIES TIMEOUT 30)
    else()
        message(STATUS "mvfst_close_provenance: GTest::gmock not found, "
                       "test not built")
    endif()

    # Old mvfst_bridge_conformance removed — replaced by shared
    # bridge_conformance_pair in core tests (13/13 scenarios).

    add_executable(test_mvfst_managed tests/test_managed.c)
    find_package(Threads REQUIRED)
    target_link_libraries(test_mvfst_managed PRIVATE moq::adapter-mvfst Threads::Threads)
    add_test(NAME mvfst_managed COMMAND test_mvfst_managed)

    add_executable(test_mvfst_loopback tests/test_loopback.cpp)
    target_link_libraries(test_mvfst_loopback PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_loopback COMMAND test_mvfst_loopback)
    set_tests_properties(mvfst_loopback PROPERTIES TIMEOUT 10)

    # Draft-18 loopback: symmetric uni-control establish + request-bidi
    # routing + subgroup data. Own binary (one QuicServer per process).
    add_executable(test_mvfst_loopback_d18 tests/test_loopback_d18.cpp)
    target_link_libraries(test_mvfst_loopback_d18 PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_loopback_d18 COMMAND test_mvfst_loopback_d18)
    set_tests_properties(mvfst_loopback_d18 PROPERTIES TIMEOUT 10)

    # Draft-22 loopback: the attaching harness binds both sessions to the
    # connection before starting them. Own binary (one QuicServer per process).
    add_executable(test_mvfst_loopback_d22 tests/test_loopback_d22.cpp)
    target_link_libraries(test_mvfst_loopback_d22 PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_loopback_d22 COMMAND test_mvfst_loopback_d22)
    set_tests_properties(mvfst_loopback_d22 PROPERTIES TIMEOUT 10 LABELS "d22")

    # Data-stream resets over real mvfst: a subgroup reset in the pass that
    # opened it, counted by PUBLISH_DONE, on the plain-reset fallback (mvfst
    # rejects a received RESET_STREAM_AT, so reliable reset is not
    # advertised). One QuicServer per process: one run per draft.
    add_executable(test_mvfst_reset_header tests/test_reset_header.cpp)
    target_link_libraries(test_mvfst_reset_header PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    foreach(_v 16 22)
        add_test(NAME mvfst_reset_header_d${_v} COMMAND test_mvfst_reset_header ${_v})
        set_tests_properties(mvfst_reset_header_d${_v} PROPERTIES TIMEOUT 30)
    endforeach()

    add_executable(test_mvfst_managed_loopback tests/test_managed_loopback.cpp)
    target_link_libraries(test_mvfst_managed_loopback PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_loopback COMMAND test_mvfst_managed_loopback)
    set_tests_properties(mvfst_managed_loopback PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_cert tests/test_managed_cert.cpp)
    target_link_libraries(test_mvfst_managed_cert PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_cert COMMAND test_mvfst_managed_cert)
    set_tests_properties(mvfst_managed_cert PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_cert_mismatch tests/test_managed_cert_mismatch.cpp)
    target_link_libraries(test_mvfst_managed_cert_mismatch PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_cert_mismatch COMMAND test_mvfst_managed_cert_mismatch)
    set_tests_properties(mvfst_managed_cert_mismatch PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_cert_dns_as_ip tests/test_managed_cert_dns_as_ip.cpp)
    target_link_libraries(test_mvfst_managed_cert_dns_as_ip PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_cert_dns_as_ip COMMAND test_mvfst_managed_cert_dns_as_ip)
    set_tests_properties(mvfst_managed_cert_dns_as_ip PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_dns tests/test_managed_dns.cpp)
    target_link_libraries(test_mvfst_managed_dns PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_dns COMMAND test_mvfst_managed_dns)
    set_tests_properties(mvfst_managed_dns PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_dns_mismatch tests/test_managed_dns_mismatch.cpp)
    target_link_libraries(test_mvfst_managed_dns_mismatch PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_dns_mismatch COMMAND test_mvfst_managed_dns_mismatch)
    set_tests_properties(mvfst_managed_dns_mismatch PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_server_loopback tests/test_managed_server_loopback.cpp)
    target_link_libraries(test_mvfst_managed_server_loopback PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_server_loopback COMMAND test_mvfst_managed_server_loopback)
    set_tests_properties(mvfst_managed_server_loopback PROPERTIES TIMEOUT 10)
    # The same flow at draft-22: both managed facades bind their sessions to
    # the connection (deferred to the first pump after the handshake).
    add_test(NAME mvfst_managed_server_loopback_d22
        COMMAND test_mvfst_managed_server_loopback 22)
    set_tests_properties(mvfst_managed_server_loopback_d22 PROPERTIES TIMEOUT 10 LABELS "d22")

    # Event-driven server on_lane_pump: a reactive server accepts + publishes with
    # NO explicit server wakes, driven only by EventBase scheduling on server_evb.
    add_executable(test_mvfst_managed_server_eventdriven
        tests/test_managed_server_eventdriven.cpp)
    target_link_libraries(test_mvfst_managed_server_eventdriven PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_mvfst_managed_server_eventdriven PRIVATE
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    add_test(NAME mvfst_managed_server_eventdriven
        COMMAND test_mvfst_managed_server_eventdriven)
    set_tests_properties(mvfst_managed_server_eventdriven PROPERTIES TIMEOUT 20)

    # Sustained drip publishing with no app wakes: one object per pump pass,
    # so later passes can only be scheduled by the facade's own
    # outbound-progress (delivery) signal.
    add_executable(test_mvfst_managed_server_drip
        tests/test_managed_server_drip.cpp)
    target_link_libraries(test_mvfst_managed_server_drip PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_server_drip
        COMMAND test_mvfst_managed_server_drip)
    set_tests_properties(mvfst_managed_server_drip PROPERTIES TIMEOUT 30)

    add_executable(test_mvfst_managed_server_multi tests/test_managed_server_multi.cpp)
    target_link_libraries(test_mvfst_managed_server_multi PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_server_multi COMMAND test_mvfst_managed_server_multi)
    set_tests_properties(mvfst_managed_server_multi PROPERTIES TIMEOUT 15)

    add_executable(test_mvfst_managed_server tests/test_managed_server.cpp)
    target_link_libraries(test_mvfst_managed_server PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_server COMMAND test_mvfst_managed_server)
    set_tests_properties(mvfst_managed_server PROPERTIES TIMEOUT 10)

    add_executable(test_mvfst_managed_negative tests/test_managed_negative.cpp)
    target_link_libraries(test_mvfst_managed_negative PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_negative COMMAND test_mvfst_managed_negative)
    set_tests_properties(mvfst_managed_negative PROPERTIES TIMEOUT 30)

    add_executable(test_mvfst_managed_server_negative tests/test_managed_server_negative.cpp)
    target_link_libraries(test_mvfst_managed_server_negative PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_server_negative COMMAND test_mvfst_managed_server_negative)
    set_tests_properties(mvfst_managed_server_negative PROPERTIES TIMEOUT 15)

    add_executable(test_mvfst_managed_stress tests/test_managed_stress.cpp)
    target_link_libraries(test_mvfst_managed_stress PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_stress COMMAND test_mvfst_managed_stress)
    set_tests_properties(mvfst_managed_stress PROPERTIES TIMEOUT 60)

    add_executable(test_mvfst_managed_goaway tests/test_managed_goaway.cpp)
    target_link_libraries(test_mvfst_managed_goaway PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_goaway COMMAND test_mvfst_managed_goaway)
    set_tests_properties(mvfst_managed_goaway PROPERTIES TIMEOUT 15)

    add_executable(test_mvfst_managed_backpressure tests/test_managed_backpressure.cpp)
    target_link_libraries(test_mvfst_managed_backpressure PRIVATE moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_backpressure COMMAND test_mvfst_managed_backpressure)
    set_tests_properties(mvfst_managed_backpressure PROPERTIES TIMEOUT 30)

    # Managed-mode outbound stream-credit gating. The test
    # observes credit block/grant counts via adapter-local accessors that are
    # NOT public API. To reach them without exporting hidden adapter symbols
    # (which a shared moq-adapter-mvfst would not expose), compile the adapter
    # sources into a default-visibility test-internals object library that
    # defines MOQ_MVFST_TESTING. The shipped adapter is unaffected: it neither
    # defines MOQ_MVFST_TESTING nor exports these symbols.
    add_library(moq-adapter-mvfst-test-internals OBJECT
        src/mvfst_adapter.cpp
        src/mvfst_endpoint_ops.cpp)
    target_include_directories(moq-adapter-mvfst-test-internals
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_link_libraries(moq-adapter-mvfst-test-internals
        PUBLIC moq::core mvfst::mvfst)
    target_compile_features(moq-adapter-mvfst-test-internals PUBLIC cxx_std_17)
    target_compile_definitions(moq-adapter-mvfst-test-internals
        PRIVATE MOQ_BUILDING MOQ_MVFST_TESTING)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(moq-adapter-mvfst-test-internals PRIVATE
            -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror> -Wno-unused-parameter)
    endif()

    add_executable(test_mvfst_managed_stream_credit tests/test_managed_stream_credit.cpp)
    target_link_libraries(test_mvfst_managed_stream_credit PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    add_test(NAME mvfst_managed_stream_credit COMMAND test_mvfst_managed_stream_credit)
    set_tests_properties(mvfst_managed_stream_credit PROPERTIES TIMEOUT 30)

    # Receive admission (held input) over a real loopback, one wire profile
    # per process (loopback_pair is one QuicServer per process). Observes the
    # adapter's held-chunk transitions through the test-internals seam.
    add_executable(test_mvfst_hold_input tests/test_hold_input.cpp)
    target_link_libraries(test_mvfst_hold_input PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    # One connection per process: the loopback schedule, then the injected
    # rows (crafted read results through the test-internals input seam).
    foreach(_v 16 18)
        add_test(NAME mvfst_hold_input_d${_v} COMMAND test_mvfst_hold_input ${_v})
        set_tests_properties(mvfst_hold_input_d${_v} PROPERTIES TIMEOUT 60)
        foreach(_mode fin wb backing fail-hold fail-copy fail-replay)
            add_test(NAME mvfst_hold_input_${_mode}_d${_v}
                COMMAND test_mvfst_hold_input ${_v} ${_mode})
            set_tests_properties(mvfst_hold_input_${_mode}_d${_v} PROPERTIES TIMEOUT 60)
        endforeach()
    endforeach()

    # Application service-deadline fold: drives compute_earliest_deadline() (the
    # shared source for the client deadline_to and server server_deadline_to
    # reschedules) through the test-internals seam. No network.
    add_executable(test_mvfst_managed_app_deadline tests/test_managed_app_deadline.cpp)
    target_link_libraries(test_mvfst_managed_app_deadline PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    add_test(NAME mvfst_managed_app_deadline COMMAND test_mvfst_managed_app_deadline)
    set_tests_properties(mvfst_managed_app_deadline PROPERTIES TIMEOUT 30)

    # create(), wait() and stop() against the network thread and each other:
    # the interleaving hooks hold one side where it must not lose the other's
    # publication. Lifecycle-only clients; no network.
    add_executable(test_mvfst_managed_stop_wait tests/test_managed_stop_wait.cpp)
    target_link_libraries(test_mvfst_managed_stop_wait PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_mvfst_managed_stop_wait PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    foreach(_row init stop waiters stops)
        add_test(NAME mvfst_managed_stop_wait_${_row}
            COMMAND test_mvfst_managed_stop_wait ${_row})
        set_tests_properties(mvfst_managed_stop_wait_${_row} PROPERTIES TIMEOUT 60)
    endforeach()

    # Managed client contract: the client session outlives stop() and the
    # first transport offer is standard QUIC v1 (loopback UDP capture, no
    # responding server or completed TLS handshake).
    add_executable(test_mvfst_managed_client_contract
        tests/test_managed_client_contract.cpp)
    target_link_libraries(test_mvfst_managed_client_contract PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    add_test(NAME mvfst_managed_client_contract
        COMMAND test_mvfst_managed_client_contract)
    set_tests_properties(mvfst_managed_client_contract PROPERTIES TIMEOUT 30)

    # Managed EventBase lifetime: an application call into a published
    # EventBase (wake, stop, the thread check) never overlaps that EventBase's
    # retirement and destruction. Observed through the test-internals lease
    # probe; one case per process (one QuicServer per process).
    add_executable(test_mvfst_managed_evb_lifetime
        tests/test_managed_evb_lifetime.cpp)
    target_link_libraries(test_mvfst_managed_evb_lifetime PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_mvfst_managed_evb_lifetime PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    foreach(_case client-enqueue client-notify client-drain client-live
                  client-after server-enqueue server-thread
                  client-notify-cleanup client-live-cleanup client-drain-error
                  client-early-setup client-early-keepalive)
        add_test(NAME mvfst_managed_evb_lifetime_${_case}
            COMMAND test_mvfst_managed_evb_lifetime ${_case})
        set_tests_properties(mvfst_managed_evb_lifetime_${_case}
            PROPERTIES TIMEOUT 60)
    endforeach()

    # Managed keepalive: keep_alive_interval_ms reaches the QUIC settings the
    # facade's connections carry; 0 and prefix-sized callers leave it off.
    add_executable(test_mvfst_managed_keepalive
        tests/test_managed_keepalive.cpp)
    target_link_libraries(test_mvfst_managed_keepalive PRIVATE
        moq-adapter-mvfst-test-internals mvfst::mvfst)
    add_test(NAME mvfst_managed_keepalive
        COMMAND test_mvfst_managed_keepalive)
    set_tests_properties(mvfst_managed_keepalive PROPERTIES TIMEOUT 30)

    # Same-TU access to the real fatal path without an exported testing hook.
    add_executable(test_mvfst_managed_fatal_history
        tests/test_managed_fatal_history.cpp src/mvfst_endpoint_ops.cpp)
    target_include_directories(test_mvfst_managed_fatal_history PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include)
    target_link_libraries(test_mvfst_managed_fatal_history PRIVATE
        moq::core mvfst::mvfst fmt::fmt Threads::Threads)
    target_compile_features(test_mvfst_managed_fatal_history PRIVATE cxx_std_17)
    target_compile_definitions(test_mvfst_managed_fatal_history PRIVATE MOQ_BUILDING)
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(test_mvfst_managed_fatal_history PRIVATE
            -Wall -Wextra -Wpedantic
            $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror> -Wno-unused-parameter)
    endif()
    foreach(_version 16 18)
        add_test(NAME mvfst_managed_fatal_history_d${_version}
            COMMAND test_mvfst_managed_fatal_history ${_version})
        set_tests_properties(mvfst_managed_fatal_history_d${_version} PROPERTIES TIMEOUT 15)
    endforeach()

    # Real-transport idle app-deadline: each EventBase one-shot timer (client
    # deadline_to, server server_deadline_to) fires from the folded deadline and
    # reschedules, with no manual wakes. Counts only deadline-driven pumps.
    add_executable(test_mvfst_managed_app_deadline_timer
        tests/test_managed_app_deadline_timer.cpp)
    target_link_libraries(test_mvfst_managed_app_deadline_timer PRIVATE
        moq::adapter-mvfst mvfst::mvfst)
    add_test(NAME mvfst_managed_app_deadline_timer
        COMMAND test_mvfst_managed_app_deadline_timer)
    set_tests_properties(mvfst_managed_app_deadline_timer PROPERTIES TIMEOUT 40)

    if(MOQ_BUILD_PACKAGE_EXPORTS)
    # -- Build-tree consumer tests ------------------------------------
    include(tests/consumer_context.cmake)
    set(MOQ_ADAPTER_CONSUMER_TEST_ROOT "" CACHE PATH "Private adapter consumer test artifacts")
    set(_consumer_root "${CMAKE_CURRENT_BINARY_DIR}")
    if(MOQ_ADAPTER_CONSUMER_TEST_ROOT)
        set(_consumer_root "${MOQ_ADAPTER_CONSUMER_TEST_ROOT}/mvfst")
    endif()
    file(MAKE_DIRECTORY "${_consumer_root}")
    set(_consumer_cache "${_consumer_root}/parent-context.cmake")
    moq_write_consumer_context("${_consumer_cache}")
    # C-only consumer: configure + build against build-tree config.
    set(_c_consumer_src "${CMAKE_CURRENT_SOURCE_DIR}/tests/c_consumer_test")
    set(_c_consumer_bin "${_consumer_root}/c_consumer_build")
    file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/run_c_consumer_test.cmake"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    -S \"${_c_consumer_src}\"\n"
        "    -B \"${_c_consumer_bin}\"\n"
        "    \"-Dlibmoq5_DIR=${PROJECT_BINARY_DIR}\"\n"
        "    -C \"${_consumer_cache}\"\n"
        "    -G \"${CMAKE_GENERATOR}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"configure failed\")\nendif()\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    --build \"${_c_consumer_bin}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"build failed\")\nendif()\n")
    add_test(NAME mvfst_c_consumer_build
        COMMAND ${CMAKE_COMMAND} -P
            "${CMAKE_CURRENT_BINARY_DIR}/run_c_consumer_test.cmake")
    set_tests_properties(mvfst_c_consumer_build PROPERTIES TIMEOUT 60)

    # -- Install-tree consumer tests ----------------------------------
    # Install to a temp prefix, then build C and C++ consumers against it.
    set(_cxx_consumer_src "${CMAKE_CURRENT_SOURCE_DIR}/tests/cxx_consumer_test")
    set(_install_prefix "${_consumer_root}/install_test_prefix")
    set(_install_c_bin "${_consumer_root}/install_c_consumer_build")
    set(_install_cxx_bin "${_consumer_root}/install_cxx_consumer_build")

    file(WRITE "${CMAKE_CURRENT_BINARY_DIR}/run_install_consumer_test.cmake"
        "# Build before install to ensure targets are up to date\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    --build \"${PROJECT_BINARY_DIR}\"\n"
        "    --target moq-core moq-adapter-mvfst\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"build failed\")\nendif()\n"
        "\n"
        "# Install libmoq to temp prefix\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    --install \"${PROJECT_BINARY_DIR}\"\n"
        "    --prefix \"${_install_prefix}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"install failed\")\nendif()\n"
        "\n"
        "# C consumer against install-tree\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    -S \"${_c_consumer_src}\"\n"
        "    -B \"${_install_c_bin}\"\n"
        "    \"-Dlibmoq5_DIR=${_install_prefix}/${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5\"\n"
        "    -C \"${_consumer_cache}\"\n"
        "    -G \"${CMAKE_GENERATOR}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"C consumer configure failed\")\nendif()\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    --build \"${_install_c_bin}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"C consumer build failed\")\nendif()\n"
        "\n"
        "# C++ consumer against install-tree\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    -S \"${_cxx_consumer_src}\"\n"
        "    -B \"${_install_cxx_bin}\"\n"
        "    \"-Dlibmoq5_DIR=${_install_prefix}/${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5\"\n"
        "    -C \"${_consumer_cache}\"\n"
        "    -G \"${CMAKE_GENERATOR}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"C++ consumer configure failed\")\nendif()\n"
        "execute_process(COMMAND \${CMAKE_COMMAND}\n"
        "    --build \"${_install_cxx_bin}\"\n"
        "    RESULT_VARIABLE rc)\n"
        "if(rc)\n  message(FATAL_ERROR \"C++ consumer build failed\")\nendif()\n")
    add_test(NAME mvfst_install_consumer_build
        COMMAND ${CMAKE_COMMAND} -P
            "${CMAKE_CURRENT_BINARY_DIR}/run_install_consumer_test.cmake")
    set_tests_properties(mvfst_install_consumer_build PROPERTIES TIMEOUT 120)
    endif()
endif()
