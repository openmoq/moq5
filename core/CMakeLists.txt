add_library(moq-core
    src/version.c
    src/types.c
    src/wire/quic_varint.c
    src/wire/vi64.c
    src/wire/kvp.c
    src/wire/buf.c
    src/wire/control_d16.c
    src/wire/control_d18.c
    src/wire/control_d22.c
    src/wire/params_d22.c
    src/wire/messages_d22.c
    src/location.c
    src/base/rcbuf.c
    src/session/session.c
    src/session/session_setup.c
    src/session/transport_binding.c
    src/session/session_subscribe.c
    src/session/session_fetch.c
    src/session/session_publish.c
    src/session/session_track_status.c
    src/session/session_track_hist.c
    src/session/session_cluster.c
    src/session/session_namespace.c
    src/session/session_namespace_sub.c
    src/session/session_namespace_update.c
    src/session/session_subscribe_tracks.c
    src/session/session_subgroup.c
    src/session/session_receive.c
    src/session/session_malformed.c
    src/session/session_auth.c
    src/session/profile_d16.c
    src/session/profile_d18.c
    src/session/profile_d22.c
    src/session/request_stream.c
    src/session/profile_registry.c
    src/session/request_lifetime.c
    src/session/fill_owner.c
    src/session/fill_range.c
    src/session/fill_input.c
    src/session/session_fill.c
    src/session/location_d22.c
    src/facade/publisher.c
    src/facade/subscriber.c
    src/bridge/transport_bridge.c
    src/bridge/stream_order.c
    src/url.c
)

add_library(moq::core ALIAS moq-core)

target_include_directories(moq-core
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
)

target_compile_features(moq-core PUBLIC c_std_11)

set_target_properties(moq-core PROPERTIES
    C_VISIBILITY_PRESET hidden
    OUTPUT_NAME moq5-core
    EXPORT_NAME core
)

moq_set_library_version(moq-core)
install(TARGETS moq-core
    EXPORT libmoq5Targets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})

install(DIRECTORY include/moq
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
    FILES_MATCHING PATTERN "*.h"
    PATTERN "transport_bridge.h" EXCLUDE)

moq_install_tier_pc(libmoq5-core "Sans-I/O MoQ protocol core" "" "-lmoq5-core")

target_compile_definitions(moq-core PRIVATE MOQ_BUILDING)
if(NOT BUILD_SHARED_LIBS)
    target_compile_definitions(moq-core PUBLIC MOQ_STATIC)
endif()

if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    target_compile_options(moq-core PRIVATE -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
elseif(MSVC)
    target_compile_options(moq-core PRIVATE $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:/WX>)
endif()

# Static library for white-box tests and fuzzers that access internal symbols.
# Identical sources but without hidden visibility. Not installed.
if(MOQ_BUILD_TESTS OR MOQ_BUILD_FUZZ)
    add_library(moq-core-test-internals STATIC
        src/version.c src/types.c
        src/wire/quic_varint.c src/wire/vi64.c src/wire/kvp.c src/wire/buf.c
        src/wire/control_d16.c src/wire/control_d18.c
        src/wire/control_d22.c src/wire/params_d22.c src/wire/messages_d22.c src/location.c
        src/base/rcbuf.c
        src/session/session.c src/session/session_setup.c
        src/session/transport_binding.c
        src/session/session_subscribe.c src/session/session_fetch.c
        src/session/session_publish.c src/session/session_track_status.c
        src/session/session_track_hist.c
        src/session/session_cluster.c
        src/session/session_namespace.c src/session/session_namespace_sub.c
        src/session/session_namespace_update.c
        src/session/session_subscribe_tracks.c
        src/session/session_subgroup.c src/session/session_receive.c
        src/session/session_malformed.c
        src/session/session_auth.c src/session/profile_d16.c
        src/session/profile_d18.c src/session/profile_d22.c src/session/request_stream.c
        src/session/profile_registry.c src/session/request_lifetime.c
        src/session/fill_owner.c src/session/fill_range.c src/session/fill_input.c
        src/session/session_fill.c src/session/location_d22.c
        src/facade/publisher.c src/facade/subscriber.c
        src/bridge/transport_bridge.c
        src/bridge/stream_order.c
        src/url.c
    )
    target_include_directories(moq-core-test-internals
        PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    )
    target_compile_features(moq-core-test-internals PUBLIC c_std_11)
    if(CMAKE_C_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        target_compile_options(moq-core-test-internals PRIVATE
            -Wall -Wextra -Wpedantic $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
    endif()
    # White-box instrumentation compiled ONLY into this internals-only static
    # lib -- never the shipping moq-core library/dylib (verified with nm in CI
    # symbol-hygiene checks): publisher admission counters for exactly-once
    # retry tests, and deferred-completion sweep scan counters.
    target_compile_definitions(moq-core-test-internals PRIVATE
        MOQ_PUB_TESTING          # publisher admission counters
        MOQ_SESSION_SWEEP_TESTING)  # sweep + budget-context instrumentation
endif()
