cmake_minimum_required(VERSION 3.20)

# Let capable linkers de-duplicate repeated link items (one library reached
# through several targets), while traditional one-pass linkers keep the
# repetitions they need.
if(POLICY CMP0156)
    cmake_policy(SET CMP0156 NEW)
endif()
if(POLICY CMP0179)
    cmake_policy(SET CMP0179 NEW)
endif()
if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()

# Toolchains select their own rules during project(); do not preempt that choice.
if(NOT CMAKE_TOOLCHAIN_FILE AND "$ENV{CMAKE_TOOLCHAIN_FILE}" STREQUAL "")
    include("${CMAKE_CURRENT_LIST_DIR}/cmake/MoqAppleAbiProbe.cmake")
endif()

# The version is core/include/moq/version.h's, read before project() so the
# project, its libraries and its packages carry it (cmake/MoqVersion.cmake).
include("${CMAKE_CURRENT_LIST_DIR}/cmake/MoqVersion.cmake")

project(libmoq5
    VERSION ${MOQ_LIBRARY_VERSION}
    LANGUAGES C
    DESCRIPTION "Sans-I/O Media over QUIC Transport library"
)

# -- Build options --------------------------------------------------
# An embedding project owns its install and the export sets of the source
# dependencies it supplies, so the package defaults to OFF there. Derived here
# because PROJECT_IS_TOP_LEVEL needs CMake 3.21.
if(CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(_MOQ_IS_TOP_LEVEL ON)
else()
    set(_MOQ_IS_TOP_LEVEL OFF)
endif()
option(MOQ_BUILD_PACKAGE_EXPORTS "Generate and install the LibMoQ CMake package"
    ${_MOQ_IS_TOP_LEVEL})
option(MOQ_BUILD_TESTS             "Build test suite"               ON)
option(MOQ_BUILD_SIM               "Build moq-sim"                  ${MOQ_BUILD_TESTS})
option(MOQ_BUILD_ADAPTER_PICOQUIC  "Build picoquic adapter"         OFF)
option(MOQ_BUILD_CPP_BINDING       "Build C++ binding"              OFF)
option(MOQ_BUILD_RUST_BINDING      "Qualify the Rust binding (cargo rows over the staged SDK)" OFF)
option(MOQ_BUILD_LOC               "Build moq-loc LOC helpers"      ON)
option(MOQ_BUILD_MSF               "Build moq-msf catalog parser"   OFF)
option(MOQ_BUILD_CMAF              "Build moq-cmaf segment parser"  ON)
option(MOQ_BUILD_MPEG2TS           "Build moq-mpeg2ts MPEG-2 TS packaging helpers" OFF)
option(MOQ_BUILD_CODEC_SIGNALING   "Build the codec-signaling helpers" ON)
option(MOQ_BUILD_CMAF_PACKAGER     "Build the single-track CMAF writer" OFF)
if(MOQ_BUILD_CMAF_PACKAGER AND
   (NOT MOQ_BUILD_CMAF OR NOT MOQ_BUILD_CODEC_SIGNALING))
    message(FATAL_ERROR
        "MOQ_BUILD_CMAF_PACKAGER=ON requires MOQ_BUILD_CMAF=ON and MOQ_BUILD_CODEC_SIGNALING=ON")
endif()
option(MOQ_BUILD_LOCMAF            "Build moq-locmaf LOCMAF encoder/decoder" OFF)
if(MOQ_BUILD_LOCMAF AND NOT MOQ_BUILD_CMAF)
    message(FATAL_ERROR "MOQ_BUILD_LOCMAF=ON requires MOQ_BUILD_CMAF=ON")
endif()
if(MOQ_BUILD_LOC AND MOQ_BUILD_CMAF)
    set(_MOQ_MEDIA_OBJECT_DEFAULT ON)
else()
    set(_MOQ_MEDIA_OBJECT_DEFAULT OFF)
endif()
option(MOQ_BUILD_MEDIA_OBJECT      "Build moq-media-object normalizer" ${_MOQ_MEDIA_OBJECT_DEFAULT})
option(MOQ_BUILD_PLAYBACK          "Build moq-playback pipeline"    OFF)
option(MOQ_BUILD_SERVICE           "Build moq-service (endpoint + media service tier)" OFF)
option(MOQ_BUILD_BENCHMARKS        "Build benchmarks"               OFF)
option(MOQ_BUILD_EXAMPLES          "Build LibMoQ example programs"  ON)
option(MOQ_BUILD_PQ_THREADED       "Build threaded picoquic helper" OFF)
set(MOQ_PICOQUIC_VERIFY_BACKEND "auto" CACHE STRING
    "picoquic certificate verifier backend: auto, openssl, or mbedtls")
set_property(CACHE MOQ_PICOQUIC_VERIFY_BACKEND PROPERTY STRINGS
    auto openssl mbedtls)
option(MOQ_BUILD_INTEROP_CLIENT    "Build interop test client"      OFF)
# picoquic links picotls, which installs nothing itself. A distribution that
# packages picotls turns this off: the package then names the archives where
# they are.
option(MOQ_INSTALL_PICOTLS
    "Install the prebuilt picotls archives a source-built picoquic links" ON)
option(MOQ_BUILD_RELAY "Build relay libraries and command (compatibility option)" OFF)
option(MOQ_BUILD_RELAY_CORE "Build the transport-independent relay engine" ${MOQ_BUILD_RELAY})
option(MOQ_BUILD_RELAY_RUNTIME "Build the session binding and shard runtime" ${MOQ_BUILD_RELAY})
option(MOQ_BUILD_RELAY_TOOL "Build the moq5-relay command and administration tier" ${MOQ_BUILD_RELAY})
if(MOQ_BUILD_RELAY_RUNTIME AND NOT MOQ_BUILD_RELAY_CORE)
    message(FATAL_ERROR "MOQ_BUILD_RELAY_RUNTIME requires MOQ_BUILD_RELAY_CORE")
endif()
if(MOQ_BUILD_RELAY_TOOL AND NOT MOQ_BUILD_RELAY_RUNTIME)
    message(FATAL_ERROR "MOQ_BUILD_RELAY_TOOL requires MOQ_BUILD_RELAY_RUNTIME")
endif()
option(MOQ_BUILD_ADAPTER_MVFST     "Build mvfst QUIC adapter"       OFF)
option(MOQ_BUILD_ADAPTER_PROXYGEN  "Build proxygen WebTransport adapter" OFF)
option(MOQ_BUILD_ADAPTER_PICO_WT   "Build picoquic WebTransport adapter" OFF)
option(MOQ_BUILD_ADAPTER_WTQUIC    "Build wtquic WebTransport adapter" OFF)
# Declared HERE, not inside the adapter's test block, so that requesting it
# without its prerequisites is a named refusal rather than an unused variable.
option(MOQ_WTQUIC_ORIGIN_GATE
    "Build the native WebTransport Origin authorization fixture" OFF)
option(MOQ_BUILD_ADAPTER_MSQUIC    "Build MsQuic raw-QUIC adapter"  OFF)
option(MOQ_BUILD_WTQUIC_NETWORK_MANAGED
    "Build the managed MoQ client over wtquic Network.framework (Apple)" OFF)
option(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED
    "Build the managed MoQ facade over wtquic's MsQuic backend" OFF)
option(MOQ_BUILD_MSQUIC_MANAGED    "Build managed MsQuic raw-QUIC helper" OFF)
option(MOQ_PICO_WT_BUILD_LOOPBACK "Build pico_wt loopback test (needs picoquic-test)" OFF)
option(MOQ_BUILD_PICO_WT_MANAGED  "Build managed picoquic WebTransport helper" OFF)
option(MOQ_BUILD_WASM_WT_MANAGED  "Build the browser (Emscripten) WebTransport facade" OFF)
option(MOQ_BUILD_FUZZ              "Build fuzz targets"             OFF)
option(MOQ_REQUIRE_FUZZ            "Fail if fuzz targets cannot be built" OFF)
# Black-box JSONL probe over the MSF/CMSF catalog parser (requires moq-msf).
option(MOQ_BUILD_MEDIA_PROBE       "Build the moq_media_probe tool"  OFF)

# Treat warnings as errors for libmoq-OWNED targets only. Applied PRIVATE
# (or directory-scope in dirs that define only owned targets) so it never
# reaches dependency targets, generated/imported targets, installed/
# exported interfaces, or cold-consumer builds. Default OFF; CI/dev
# presets turn it ON. Consumed via the genexpr
# $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror> alongside -Wall -Wextra
# -Wpedantic on each owned target.
#
# Policy / scope (audited):
#   COVERED  - core, media, sim, the shared bridge, all adapters
#              (picoquic raw + threaded, mvfst, pico_wt, proxygen) and
#              their tests, the conformance tests, the C/C++ unit+scenario
#              tests, the C++ binding's in-tree tests, and tools
#              (moq-interop-client and moq_media_probe).
#   EXCLUDED - the `moq_cpp` / adapter INTERFACE (consumer-facing) targets
#              and cold-consumer test builds (must not force -Werror on
#              downstreams); examples (demonstration code, several gated
#              behind adapter deps); benchmarks (performance code, not a
#              correctness gate); fuzz targets (built with a dedicated
#              -fsanitize=fuzzer toolchain - -Werror is orthogonal there).
option(MOQ_WARNINGS_AS_ERRORS      "Treat libmoq-owned warnings as errors" OFF)

include(GNUInstallDirs)

if(MOQ_BUILD_TESTS)
    enable_testing()
endif()

# The project is C by default. The mvfst and proxygen adapters are C++ (folly/
# fizz), and moq-service now links the mvfst C++ target directly -- so CXX must
# be enabled in this top-level scope, before any subdirectory that defines or
# links a C++ target (service/ is a sibling of adapters/mvfst, so enabling CXX
# only inside adapters/mvfst/ does not reach it). Harmless when neither adapter
# is built.
if(MOQ_BUILD_ADAPTER_MVFST OR MOQ_BUILD_ADAPTER_PROXYGEN)
    enable_language(CXX)
endif()

include(cmake/MoqDirectoryTargets.cmake)

# MSVC only exposes C11 <stdatomic.h> (used by the threaded service tier)
# behind this switch (VS 2022 17.5+). Every C target of the build gets it.
if(MSVC)
    moq_directory_targets(
        COMPILE_OPTIONS $<$<COMPILE_LANGUAGE:C>:/experimental:c11atomics>)
endif()

# -- Core (always built) -------------------------------------------
include(cmake/MoqTierPkgConfig.cmake)
add_subdirectory(core)

# -- Simulation -----------------------------------------------------
if(MOQ_BUILD_SIM)
    add_subdirectory(sim)
endif()

# -- LOC helpers ----------------------------------------------------
if(MOQ_BUILD_LOC)
    add_subdirectory(media/loc)
endif()

# -- CMAF segment parser --------------------------------------------
if(MOQ_BUILD_CMAF)
    add_subdirectory(media/cmaf)
endif()

# -- MPEG-2 TS packaging helpers --------------------------------------
# Depends only on moq-core. Built before the media object normalizer, which
# links it (and accepts the mpeg2ts packaging) when this target exists.
if(MOQ_BUILD_MPEG2TS)
    add_subdirectory(media/mpeg2ts)
endif()

# -- Codec-signaling helpers ----------------------------------------
if(MOQ_BUILD_CODEC_SIGNALING)
    add_subdirectory(media/codec_signaling)
endif()

if(MOQ_BUILD_CMAF_PACKAGER)
    add_subdirectory(media/cmaf_packager)
endif()

# -- LOCMAF encoder/decoder -------------------------------------------
# Depends on moq-core and moq-cmaf; after the CMAF writer, whose round trip
# its tests use when that target exists.
if(MOQ_BUILD_LOCMAF)
    add_subdirectory(media/locmaf)
endif()

# -- Media object normalizer ----------------------------------------
if(MOQ_BUILD_MEDIA_OBJECT)
    if(NOT MOQ_BUILD_LOC)
        message(FATAL_ERROR "MOQ_BUILD_MEDIA_OBJECT=ON requires MOQ_BUILD_LOC=ON")
    endif()
    if(NOT MOQ_BUILD_CMAF)
        message(FATAL_ERROR "MOQ_BUILD_MEDIA_OBJECT=ON requires MOQ_BUILD_CMAF=ON")
    endif()
    add_subdirectory(media/object)
endif()

# -- Playback pipeline ----------------------------------------------
if(MOQ_BUILD_PLAYBACK)
    if(NOT MOQ_BUILD_MEDIA_OBJECT)
        message(FATAL_ERROR "MOQ_BUILD_PLAYBACK=ON requires MOQ_BUILD_MEDIA_OBJECT=ON")
    endif()
    add_subdirectory(media/playback)
endif()

# -- MSF catalog parser ---------------------------------------------
if(MOQ_BUILD_MSF)
    add_subdirectory(media/msf)
endif()

# -- Media tier package ---------------------------------------------
# The media tier is the five parsers together. It is offered only when all of
# them are built, so the file never names a subset. Static linking wants
# dependents before dependencies.
if(TARGET moq-loc AND TARGET moq-cmaf AND TARGET moq-mpeg2ts
   AND TARGET moq-media-object AND TARGET moq-msf)
    moq_install_tier_pc(libmoq5-media
        "MoQ media parsers: LOC, CMAF, MPEG-TS, media object and MSF catalog"
        "libmoq5-core"
        "-lmoq5-msf -lmoq5-media-object -lmoq5-cmaf -lmoq5-mpeg2ts -lmoq5-loc")
endif()

# -- LOCMAF package ---------------------------------------------------
# A tier of its own while MOQ_BUILD_LOCMAF is off by default, so the media
# tier keeps naming exactly its five parsers. <moq/locmaf.h> includes
# <moq/cmaf.h>, so the CMAF library comes with it.
if(TARGET moq-locmaf)
    moq_install_tier_pc(libmoq5-locmaf
        "MoQ LOCMAF: Low Overhead CMAF encoder and decoder"
        "libmoq5-core"
        "-lmoq5-locmaf -lmoq5-cmaf")
endif()

# -- moq_media_probe (black-box catalog-parse probe) ----------------
if(MOQ_BUILD_MEDIA_PROBE)
    if(NOT MOQ_BUILD_MSF)
        message(FATAL_ERROR "MOQ_BUILD_MEDIA_PROBE=ON requires MOQ_BUILD_MSF=ON")
    endif()
    add_subdirectory(tools/moq-media-probe)
endif()

# -- Adapters -------------------------------------------------------
# Resolve picoquic once here, at the top level, so its targets are visible to
# every adapter subdirectory. find_package(picoquic CONFIG) creates *imported*
# targets (picoquic::picoquic-core / picoquic::picohttp-core), and an imported
# target is only visible in the directory that creates it and below. Running the
# find here (root scope) makes those targets visible in all subdirectories -- in
# particular adapters/pico_wt, a sibling of adapters/picoquic that consumes
# picoquic::picohttp-core without calling find_package itself. (Source-tree mode
# add_subdirectory's picoquic here for the same reason.) FindPicoquic enforces
# the picohttp-core / WebTransport contract based on MOQ_BUILD_ADAPTER_PICO_WT.
if(MOQ_BUILD_ADAPTER_PICOQUIC OR MOQ_BUILD_ADAPTER_PICO_WT)
    list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
    set(_MOQ_PICOQUIC_SOURCE_ADDED FALSE)
    find_package(Picoquic REQUIRED)
    include(MoqPicoquicPkgConfig)
    if(MOQ_BUILD_PACKAGE_EXPORTS AND _MOQ_PICOQUIC_SOURCE_ADDED)
        # Cross-export closure retains the provider's own set and namespace.
        # Cold consumers import these exact configured producer artifacts.
        export(EXPORT picoquic-targets NAMESPACE picoquic::
            FILE "${CMAKE_CURRENT_BINARY_DIR}/libmoq5PicoquicBuildTargets.cmake")
    endif()
endif()

if(MOQ_BUILD_ADAPTER_PICOQUIC)
    add_subdirectory(adapters/picoquic)
    if(MOQ_BUILD_EXAMPLES)
        add_subdirectory(examples/picoquic)
        if(MOQ_BUILD_LOC AND MOQ_BUILD_MSF AND MOQ_BUILD_CMAF AND MOQ_BUILD_PLAYBACK)
            add_subdirectory(examples/local-media)
        endif()
    endif()
endif()

if(MOQ_BUILD_PQ_THREADED AND NOT MOQ_BUILD_ADAPTER_PICOQUIC)
    message(FATAL_ERROR "MOQ_BUILD_PQ_THREADED=ON requires MOQ_BUILD_ADAPTER_PICOQUIC=ON")
endif()

# -- mvfst adapter ---------------------------------------------------
if(MOQ_BUILD_ADAPTER_MVFST)
    add_subdirectory(adapters/mvfst)
    if(MOQ_BUILD_EXAMPLES)
        add_subdirectory(examples/mvfst)
    endif()
endif()

if(MOQ_BUILD_ADAPTER_PROXYGEN)
    add_subdirectory(adapters/proxygen)
endif()

# -- wtquic adapter (WebTransport over HTTP/3, backend-neutral) -------
# An explicitly requested fixture must never be silently absent. Each missing
# prerequisite is named on its own, so the message says what to turn on rather
# than leaving CMake's unused-variable notice as the only clue.
if(MOQ_WTQUIC_ORIGIN_GATE)
    if(NOT MOQ_BUILD_TESTS)
        message(FATAL_ERROR
            "MOQ_WTQUIC_ORIGIN_GATE=ON requires MOQ_BUILD_TESTS=ON")
    endif()
    if(NOT MOQ_BUILD_ADAPTER_WTQUIC)
        message(FATAL_ERROR
            "MOQ_WTQUIC_ORIGIN_GATE=ON requires MOQ_BUILD_ADAPTER_WTQUIC=ON")
    endif()
    if(NOT MOQ_BUILD_WTQUIC_MSQUIC_MANAGED)
        message(FATAL_ERROR
            "MOQ_WTQUIC_ORIGIN_GATE=ON requires "
            "MOQ_BUILD_WTQUIC_MSQUIC_MANAGED=ON")
    endif()
endif()

if(MOQ_BUILD_ADAPTER_WTQUIC)
    # wtquic installs a CMake package; point CMAKE_PREFIX_PATH at its
    # install prefix (e.g. the workspace local-prefix).
    # the ADAPTER needs only the wtquic core; msquic is found as an
    # OPTIONAL component because the adapter's real-transport tests
    # (and the interop tool) drive it explicitly.
    find_package(wtquic CONFIG QUIET OPTIONAL_COMPONENTS msquic network)
    if(NOT wtquic_FOUND)
        message(FATAL_ERROR
            "MOQ_BUILD_ADAPTER_WTQUIC=ON but the wtquic package was not found. Install wtquic "
            "(cmake --install <wtquic-build> --prefix <prefix>) and "
            "configure with -DCMAKE_PREFIX_PATH=<prefix>, or set "
            "-Dwtquic_DIR=<directory containing wtquicConfig.cmake>. "
            "The MsQuic backend requires MsQuic >= 2.5.9: set "
            "-Dmsquic_DIR=<prefix>/share/msquic for an installed provider, "
            "or -DWTQ_MSQUIC_ROOT=<MsQuic source with build/bin library>. "
            "See scripts/setup_msquic_deps.sh and scripts/setup_wtquic_deps.sh.")
    endif()
    include(cmake/MoqWtquicApi.cmake)
    moq_check_wtquic_api(_moq_wt_api_ok _moq_wt_api_reason)
    if(NOT _moq_wt_api_ok)
        message(FATAL_ERROR "${_moq_wt_api_reason}")
    endif()
    add_subdirectory(adapters/wtquic)
    if(MOQ_BUILD_TESTS)
        set(_wt_probe_context)
        foreach(_v CMAKE_TOOLCHAIN_FILE CMAKE_C_COMPILER CMAKE_CXX_COMPILER
                   CMAKE_C_FLAGS CMAKE_CXX_FLAGS CMAKE_EXE_LINKER_FLAGS
                   CMAKE_OSX_SYSROOT CMAKE_OSX_ARCHITECTURES CMAKE_OSX_DEPLOYMENT_TARGET
                   CMAKE_SYSROOT CMAKE_SYSTEM_NAME CMAKE_SYSTEM_PROCESSOR)
            if(_v MATCHES "^CMAKE_SYSTEM_(NAME|PROCESSOR)$" AND NOT CMAKE_CROSSCOMPILING)
                continue()
            endif()
            if(DEFINED ${_v} AND NOT "${${_v}}" STREQUAL "")
                string(REPLACE ";" "\\;" _value "${${_v}}")
                list(APPEND _wt_probe_context "-D${_v}=${_value}")
            endif()
        endforeach()
        add_test(NAME wtquic_api_discovery COMMAND "${CMAKE_COMMAND}"
            "-DMOQ_SOURCE=${CMAKE_CURRENT_SOURCE_DIR}"
            "-DWORK=${CMAKE_CURRENT_BINARY_DIR}/wtquic-api-discovery"
            "-DGENERATOR=${CMAKE_GENERATOR}" ${_wt_probe_context}
            "-DCONFIG=$<CONFIG>"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/cmake/wtquic_api_discovery.cmake")
    endif()
endif()

if(MOQ_BUILD_WTQUIC_NETWORK_MANAGED AND NOT MOQ_BUILD_ADAPTER_WTQUIC)
    message(FATAL_ERROR
        "MOQ_BUILD_WTQUIC_NETWORK_MANAGED=ON requires "
        "MOQ_BUILD_ADAPTER_WTQUIC=ON")
endif()

if(MOQ_BUILD_WTQUIC_MSQUIC_MANAGED AND NOT MOQ_BUILD_ADAPTER_WTQUIC)
    message(FATAL_ERROR
        "MOQ_BUILD_WTQUIC_MSQUIC_MANAGED=ON requires "
        "MOQ_BUILD_ADAPTER_WTQUIC=ON")
endif()

if(MOQ_BUILD_MSQUIC_MANAGED AND NOT MOQ_BUILD_ADAPTER_MSQUIC)
    message(FATAL_ERROR
        "MOQ_BUILD_MSQUIC_MANAGED=ON requires MOQ_BUILD_ADAPTER_MSQUIC=ON")
endif()

# -- msquic adapter (raw MoQ over QUIC, MsQuic-backed) ----------------
if(MOQ_BUILD_ADAPTER_MSQUIC)
    # MsQuic resolves via an installed msquic CMake package (e.g.
    # Homebrew libmsquic) or a checkout at MOQ_MSQUIC_ROOT.
    list(APPEND CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake)
    find_package(MsQuic)
    if(NOT MsQuic_FOUND)
        message(FATAL_ERROR
            "MOQ_BUILD_ADAPTER_MSQUIC=ON but MsQuic was not found. "
            "Install an msquic CMake package (e.g. brew install "
            "libmsquic) and configure with -DCMAKE_PREFIX_PATH=<prefix>, "
            "or set -DMOQ_MSQUIC_ROOT=<msquic-checkout> (header at "
            "src/inc/msquic.h, library under build/bin/).")
    endif()
    add_subdirectory(adapters/msquic)
endif()

if(MOQ_BUILD_WASM_WT_MANAGED)
    if(NOT EMSCRIPTEN)
        message(FATAL_ERROR
            "MOQ_BUILD_WASM_WT_MANAGED=ON requires an Emscripten toolchain "
            "(emcmake cmake ...): it drives the browser's WebTransport API")
    endif()
    add_subdirectory(adapters/wasm_wt)
endif()

if(MOQ_BUILD_PICO_WT_MANAGED AND NOT MOQ_BUILD_ADAPTER_PICO_WT)
    message(FATAL_ERROR
        "MOQ_BUILD_PICO_WT_MANAGED=ON requires MOQ_BUILD_ADAPTER_PICO_WT=ON")
endif()

if(MOQ_BUILD_ADAPTER_PICO_WT)
    if(NOT MOQ_BUILD_ADAPTER_PICOQUIC)
        message(FATAL_ERROR
            "MOQ_BUILD_ADAPTER_PICO_WT=ON requires MOQ_BUILD_ADAPTER_PICOQUIC=ON")
    endif()
    add_subdirectory(adapters/pico_wt)
    if(MOQ_BUILD_EXAMPLES)
        add_subdirectory(examples/pico_wt)
    endif()
endif()

# -- Service tier (endpoint + media receiver/sender) ----------------
# After the adapters: the endpoint links the managed facades when built.
# The media receiver/sender surface depends on the MSF catalog parser and
# the media-object helpers; the service tier is one library by design, so
# the prerequisites are explicit (no silent option mutation).
if(MOQ_BUILD_SERVICE)
    if(NOT MOQ_BUILD_MSF)
        message(FATAL_ERROR "MOQ_BUILD_SERVICE=ON requires MOQ_BUILD_MSF=ON")
    endif()
    if(NOT MOQ_BUILD_MEDIA_OBJECT)
        message(FATAL_ERROR
            "MOQ_BUILD_SERVICE=ON requires MOQ_BUILD_MEDIA_OBJECT=ON")
    endif()
    add_subdirectory(service)
endif()

if(MOQ_BUILD_INTEROP_CLIENT)
    if(NOT MOQ_BUILD_ADAPTER_PICOQUIC OR NOT MOQ_BUILD_PQ_THREADED)
        message(FATAL_ERROR
            "MOQ_BUILD_INTEROP_CLIENT=ON requires MOQ_BUILD_ADAPTER_PICOQUIC=ON and MOQ_BUILD_PQ_THREADED=ON")
    endif()
    add_subdirectory(tools/moq-interop-client)
    if(MOQ_BUILD_TESTS)
        add_test(NAME interop_client_smoke
                 COMMAND ${CMAKE_COMMAND} -E env sh
                         ${CMAKE_CURRENT_SOURCE_DIR}/scripts/smoke_interop_client.sh
                         ${PROJECT_BINARY_DIR})
        set_tests_properties(interop_client_smoke PROPERTIES
            TIMEOUT 30
            LABELS "interop;smoke")
    endif()
endif()

if(MOQ_BUILD_RELAY_CORE)
    add_subdirectory(relay)
endif()
if(MOQ_BUILD_RELAY_TOOL)
    add_subdirectory(tools/moq5-relay)
endif()
include(cmake/MoqServiceNativeTests.cmake)
if(MOQ_BUILD_RELAY_CORE)
    if(MOQ_BUILD_TESTS)
        add_test(NAME relay_boundary
                 COMMAND ${CMAKE_COMMAND} -E env bash
                         ${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_relay_boundary.sh)
        # a static source-layering check: deterministic, no physical surface — the
        # "boundary" it checks is the code layering, not a transport
        set_tests_properties(relay_boundary PROPERTIES LABELS "relay;sansio")
        # The guard's own self-test: its one exception and its neighbors.
        add_test(NAME relay_boundary_selftest
                 COMMAND ${CMAKE_COMMAND} -E env bash
                         ${CMAKE_CURRENT_SOURCE_DIR}/scripts/test_check_relay_boundary.sh)
        set_tests_properties(relay_boundary_selftest PROPERTIES LABELS "relay;sansio")
    endif()
endif()

# A static native export carries these actual private implementation edges.
# Record producer kind/compiled closure, independent of consumer build options.
set(_MOQ_MSQUIC_ATTACH_NEEDS_THREADS OFF)
if(MOQ_BUILD_MSQUIC_MANAGED AND TARGET moq-adapter-msquic)
    get_target_property(_moq_msquic_kind moq-adapter-msquic TYPE)
    if(_moq_msquic_kind STREQUAL "STATIC_LIBRARY")
        set(_MOQ_MSQUIC_ATTACH_NEEDS_THREADS ON)
    endif()
endif()
set(_MOQ_WTQUIC_NETWORK_NEEDS_THREADS OFF)
if(TARGET moq-adapter-wtquic-network-managed)
    get_target_property(_moq_network_kind moq-adapter-wtquic-network-managed TYPE)
    if(_moq_network_kind STREQUAL "STATIC_LIBRARY")
        set(_MOQ_WTQUIC_NETWORK_NEEDS_THREADS ON)
    endif()
endif()

# -- Install/export --------------------------------------------------
function(moq_install_cmake_package)
include(CMakePackageConfigHelpers)

install(EXPORT libmoq5Targets
    NAMESPACE moq::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5)

configure_package_config_file(
    cmake/libmoq5Config.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/cmake-install/libmoq5Config.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5)

# The package enforces the compatibility line: the minor version while the
# major is 0, the major from 1.0.
if(MOQ_VERSION_MAJOR EQUAL 0)
    set(_moq_package_compatibility SameMinorVersion)
else()
    set(_moq_package_compatibility SameMajorVersion)
endif()
write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5ConfigVersion.cmake
    VERSION ${MOQ_LIBRARY_VERSION}
    COMPATIBILITY ${_moq_package_compatibility})

install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/cmake-install/libmoq5Config.cmake
    ${CMAKE_CURRENT_SOURCE_DIR}/cmake/MoqWtquicApi.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5ConfigVersion.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayComponents.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5)

if(MOQ_BUILD_ADAPTER_PICOQUIC OR MOQ_BUILD_ADAPTER_PICO_WT)
    # FindPicoquic.cmake injects MoqPicoquicProjectPolicy.cmake into picoquic's
    # project() when a consumer rebuilds picoquic from source, so both ship.
    install(FILES
        cmake/FindPicoquic.cmake
        cmake/MoqPicoquicProjectPolicy.cmake
        cmake/MoqPicotlsProjectPolicy.cmake
        cmake/MoqPicotlsBuildPolicy.cmake
        cmake/MoqDirectoryTargets.cmake
        DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5)
endif()

endfunction()
if(MOQ_BUILD_PACKAGE_EXPORTS)
    moq_install_cmake_package()
endif()

# Describe the installed picoquic libraries to find_package(libmoq5): what they
# are in cmake/libmoq5StagedPicoquic.cmake.in, and where, per configuration, in
# files beside it, as install(EXPORT) does for LibMoQ's own.
function(moq_install_staged_picoquic archives)
    set(_dir "${CMAKE_CURRENT_BINARY_DIR}/cmake-install")
    set(_package_dir "${CMAKE_INSTALL_LIBDIR}/cmake/libmoq5")
    get_target_property(_type picoquic-core TYPE)
    set(MOQ_STAGED_KIND STATIC)
    set(MOQ_STAGED_CORE_LIBS "")
    set(MOQ_STAGED_PICOTLS "")
    set(MOQ_STAGED_OPENSSL OFF)
    if(_type STREQUAL "SHARED_LIBRARY")
        set(MOQ_STAGED_KIND SHARED)   # picotls and OpenSSL are linked in
    else()
        foreach(_archive IN LISTS archives)
            get_filename_component(_name "${_archive}" NAME)
            string(REGEX REPLACE "^(lib)?(picotls-[a-z]+)[.].*$" "\\2" _part "${_name}")
            if(MOQ_INSTALL_PICOTLS)
                set(_archive "\${_moq_staged_libdir}/${_name}")
            endif()
            # Targets, not paths: a linker that takes libraries in order needs
            # to be told what each archive uses.
            set(_uses picoquic::picotls-core)
            if(_part STREQUAL "picotls-core")
                set(_uses "")
            elseif(_part STREQUAL "picotls-openssl")
                list(APPEND _uses OpenSSL::Crypto)
                set(MOQ_STAGED_OPENSSL ON)
            endif()
            string(APPEND MOQ_STAGED_PICOTLS
                "add_library(picoquic::${_part} STATIC IMPORTED)\n"
                "set_target_properties(picoquic::${_part} PROPERTIES\n"
                "    IMPORTED_LOCATION \"${_archive}\"\n"
                "    INTERFACE_LINK_LIBRARIES \"${_uses}\")\n")
            list(APPEND MOQ_STAGED_CORE_LIBS "picoquic::${_part}")
        endforeach()
        if(MOQ_STAGED_OPENSSL)
            list(APPEND MOQ_STAGED_CORE_LIBS OpenSSL::SSL OpenSSL::Crypto)
        endif()
        list(APPEND MOQ_STAGED_CORE_LIBS Threads::Threads)
        if(WIN32)
            list(APPEND MOQ_STAGED_CORE_LIBS ws2_32 bcrypt)
        endif()
    endif()
    set(MOQ_STAGED_HTTP OFF)
    if("picohttp-core" IN_LIST _moq_pq_install_targets)
        set(MOQ_STAGED_HTTP ON)
    endif()
    configure_file(cmake/libmoq5StagedPicoquic.cmake.in
        "${_dir}/libmoq5StagedPicoquic.cmake" @ONLY)
    install(FILES "${_dir}/libmoq5StagedPicoquic.cmake" DESTINATION "${_package_dir}")

    set(_config "$<IF:$<CONFIG:>,NOCONFIG,$<UPPER_CASE:$<CONFIG>>>")
    set(_places "")
    foreach(_target IN LISTS _moq_pq_install_targets)
        string(APPEND _places
            "set_property(TARGET picoquic::${_target} APPEND PROPERTY IMPORTED_CONFIGURATIONS ${_config})\n")
        if(MOQ_STAGED_KIND STREQUAL "SHARED" AND WIN32)
            string(APPEND _places
                "set_target_properties(picoquic::${_target} PROPERTIES\n"
                "    IMPORTED_IMPLIB_${_config} \"\${_moq_staged_libdir}/$<TARGET_LINKER_FILE_NAME:${_target}>\"\n"
                "    IMPORTED_LOCATION_${_config} \"\${_moq_staged_bindir}/$<TARGET_FILE_NAME:${_target}>\")\n")
        else()
            string(APPEND _places
                "set_target_properties(picoquic::${_target} PROPERTIES\n"
                "    IMPORTED_LOCATION_${_config} \"\${_moq_staged_libdir}/$<TARGET_FILE_NAME:${_target}>\")\n")
        endif()
    endforeach()
    set(_file "${_dir}/libmoq5StagedPicoquic-${_config}.cmake")
    file(GENERATE OUTPUT "${_file}" CONTENT "${_places}")
    install(FILES "${_file}" DESTINATION "${_package_dir}")
endfunction()

# Stage the reachable upstream picoquic libraries into the prefix. The
# generated pkg-config files reference them with -L${libdir} (-lpicoquic-core
# in libmoq5.pc; -lpicohttp-core -lpicoquic-log -lpicoquic-core in the pico WT
# .pc, because picohttp-core uses picoquic-log). The provider subdirectory
# is excluded from the root install, so without this staging a clean
# `pkg-config --libs libmoq5` link fails with "library 'picoquic-core' not
# found". In source-tree mode they are add_subdirectory targets we can stage;
# imported/system picoquic provides its own library location (out of scope).
if(MOQ_PICOQUIC_SOURCE_DIR)
    set(_moq_pq_install_targets "")
    if(TARGET picoquic-core)
        list(APPEND _moq_pq_install_targets picoquic-core)
    endif()
    # Raw QUIC needs only core. WebTransport also needs HTTP/3 and its
    # logging dependency; the excluded provider subtree builds only the
    # targets needed by the enabled products.
    if((MOQ_BUILD_ADAPTER_PICO_WT OR MOQ_BUILD_PICO_WT_MANAGED)
       AND TARGET picohttp-core)
        list(APPEND _moq_pq_install_targets picoquic-log picohttp-core)
    endif()
    foreach(_moq_pq_target IN LISTS _moq_pq_install_targets)
        # Let CMake install versioned loader/linker names and apply the
        # target's install-name/RPATH rules, not merely copy its build file.
        # Staged provider libraries depend on one another (for example
        # picohttp-core on picoquic-log and picoquic-core), so they need the
        # same sibling search path as libmoq5-* libraries.
        moq_set_library_install_rpath(${_moq_pq_target})
        install(TARGETS ${_moq_pq_target}
            ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
            RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
    endforeach()
    moq_picotls_linked_archives(_moq_picotls_archives)
    if(_moq_pq_install_targets AND _moq_picotls_archives)
        if(MOQ_INSTALL_PICOTLS)
            install(FILES ${_moq_picotls_archives}
                DESTINATION ${CMAKE_INSTALL_LIBDIR})
        endif()
        # An mbedTLS picoquic is left to pkg-config: the package does not
        # look for mbedTLS.
        if(MOQ_BUILD_PACKAGE_EXPORTS AND NOT WITH_MBEDTLS)
            moq_install_staged_picoquic("${_moq_picotls_archives}")
        endif()
    endif()
endif()

install(FILES LICENSE.txt
    DESTINATION ${CMAKE_INSTALL_DOCDIR})

# -- pkg-config for SwiftPM systemLibrary --------------------------
# Static linking requires dependents before dependencies.
set(LIBMOQ_PC_LIBS "")

if(MOQ_BUILD_ADAPTER_PICOQUIC)
    if(MOQ_BUILD_PQ_THREADED)
        string(APPEND LIBMOQ_PC_LIBS " -lmoq5-adapter-picoquic-threaded")
    endif()
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-adapter-picoquic")
endif()
if(MOQ_BUILD_PLAYBACK)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-playback")
endif()
if(MOQ_BUILD_MSF)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-msf")
endif()
if(MOQ_BUILD_MEDIA_OBJECT)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-media-object")
endif()
if(MOQ_BUILD_CMAF_PACKAGER)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-cmaf-packager")
endif()
if(MOQ_BUILD_LOCMAF)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-locmaf")
endif()
if(MOQ_BUILD_CMAF)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-cmaf")
endif()
if(MOQ_BUILD_CODEC_SIGNALING)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-codec-signaling")
endif()
if(MOQ_BUILD_MPEG2TS)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-mpeg2ts")
endif()
if(MOQ_BUILD_LOC)
    string(APPEND LIBMOQ_PC_LIBS " -lmoq5-loc")
endif()
string(APPEND LIBMOQ_PC_LIBS " -lmoq5-core")
set(LIBMOQ_PC_CFLAGS "")
if(MOQ_BUILD_ADAPTER_PICOQUIC)
    set(_libmoq_pc_adapters moq-adapter-picoquic)
    if(MOQ_BUILD_PQ_THREADED)
        list(PREPEND _libmoq_pc_adapters moq-adapter-picoquic-threaded)
    endif()
    moq_picoquic_pkgconfig_libs(_libmoq_picoquic_pc_libs
        TARGETS ${_libmoq_pc_adapters})
    string(APPEND LIBMOQ_PC_LIBS " ${_libmoq_picoquic_pc_libs}")
    # <moq/picoquic.h> includes PicoQUIC's own headers.
    moq_picoquic_pkgconfig_cflags(_libmoq_picoquic_pc_cflags)
    if(_libmoq_picoquic_pc_cflags)
        set(LIBMOQ_PC_CFLAGS " ${_libmoq_picoquic_pc_cflags}")
    endif()
endif()
moq_pkgconfig_static_cflags(_libmoq_pc_static_cflags)
string(APPEND LIBMOQ_PC_CFLAGS "${_libmoq_pc_static_cflags}")
string(STRIP "${LIBMOQ_PC_LIBS}" LIBMOQ_PC_LIBS)

# Relocatable prefix: the .pc lands at <prefix>/<libdir>/pkgconfig, so the
# up-path from ${pcfiledir} back to <prefix> is (libdir depth + 1) levels.
# Computing it from CMAKE_INSTALL_LIBDIR handles lib, lib64, and multiarch
# dirs (lib/x86_64-linux-gnu). Lets `pkg-config libmoq5` resolve correctly
# from any install prefix, not only the configure-time CMAKE_INSTALL_PREFIX.
# (Absolute -L flags for system OpenSSL remain non-relocatable — a system
# dependency, same caveat as the picoquic CMake package.)
string(REPLACE "/" ";" _libmoq_pc_libdir_parts "${CMAKE_INSTALL_LIBDIR}")
list(LENGTH _libmoq_pc_libdir_parts _libmoq_pc_libdir_depth)
math(EXPR _libmoq_pc_ascents "${_libmoq_pc_libdir_depth} + 1")
set(LIBMOQ_PC_UP "..")
foreach(_libmoq_pc_i RANGE 2 ${_libmoq_pc_ascents})
    string(APPEND LIBMOQ_PC_UP "/..")
endforeach()

configure_file(
    cmake/libmoq5.pc.in
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5.pc
    @ONLY)

install(FILES ${CMAKE_CURRENT_BINARY_DIR}/libmoq5.pc
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)

# -- Tests ----------------------------------------------------------
if(MOQ_BUILD_TESTS)
    add_subdirectory(tests)
    # Recipes that prepare picoquic/picotls outside setup_picoquic_deps.sh
    # (the interop-client Dockerfile) must apply its tracked patch lists and
    # hand LibMoQ the picotls build-directory layout. Offline and provider-free.
    if(UNIX)
        add_test(NAME dependency_patch_consumers
            COMMAND bash "${PROJECT_SOURCE_DIR}/scripts/setup_picoquic_deps.sh"
                --check-patch-consumers)
        set_tests_properties(dependency_patch_consumers PROPERTIES
            TIMEOUT 30 LABELS "tooling")
        # The version bump writes every literal derived from version.h: its
        # self-test rewrites a copy of those files and checks each one.
        add_test(NAME release_bump_version
            COMMAND bash "${PROJECT_SOURCE_DIR}/scripts/release/bump_version.sh" --self-test)
        set_tests_properties(release_bump_version PROPERTIES
            TIMEOUT 60 LABELS "tooling")
    endif()
    # The media-player dump checker's alignment rules (synthetic runs only;
    # the live checks it serves stay opt-in).
    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(Python3_Interpreter_FOUND)
        add_test(NAME media_player_dump_alignment
            COMMAND ${Python3_EXECUTABLE} -I
                "${PROJECT_SOURCE_DIR}/scripts/check_media_player_dump.py" --self-test)
        set_tests_properties(media_player_dump_alignment PROPERTIES
            TIMEOUT 30 LABELS "tooling")
        add_test(NAME live_media_player_verdict
            COMMAND ${Python3_EXECUTABLE} -I
                "${PROJECT_SOURCE_DIR}/scripts/live_media_player_verdict.py" --self-test)
        set_tests_properties(live_media_player_verdict PROPERTIES
            TIMEOUT 30 LABELS "tooling")
    endif()
endif()

# -- Examples -------------------------------------------------------
# Examples are demonstration code and are intentionally NOT covered by
# MOQ_WARNINGS_AS_ERRORS (see the option's policy note above): they
# prioritize readability and several are gated behind adapter deps.
# MOQ_BUILD_EXAMPLES=OFF gives a library-only build (packaging /
# cross-compiles); it also removes the tests that run example binaries.
if(MOQ_BUILD_TESTS AND MOQ_BUILD_EXAMPLES)
    # Header-only example support + its unit tests (terminal-safe output,
    # example arg parsing). Pure C, no transport/service dependency.
    add_subdirectory(examples/common)

    add_executable(publisher_example examples/publisher/main.c)
    target_link_libraries(publisher_example PRIVATE moq::core)
    add_test(NAME publisher_example COMMAND publisher_example)

    add_executable(setup_handshake examples/session/setup_handshake/main.c)
    target_link_libraries(setup_handshake PRIVATE moq::core)
    add_test(NAME setup_handshake COMMAND setup_handshake)

    add_executable(sans_io_demo examples/session/sans_io_demo/main.c)
    if(TARGET moq::sim)
        target_link_libraries(sans_io_demo PRIVATE moq::sim)
        target_compile_definitions(sans_io_demo PRIVATE MOQ_DEMO_HAS_SIM)
    else()
        target_link_libraries(sans_io_demo PRIVATE moq::core)
    endif()
    add_test(NAME sans_io_demo COMMAND sans_io_demo)
endif()

# -- Consumer-facing service-tier examples --------------------------
# Built whenever the service tier is enabled (independent of MOQ_BUILD_TESTS):
# these are the high-level "start here" examples for media integrators. They
# compile against public headers + moq::service only. No add_test -- running
# them needs a relay -- but they are always compiled for coverage.
if(MOQ_BUILD_SERVICE AND MOQ_BUILD_EXAMPLES)
    if(EMSCRIPTEN)
        # A browser build runs no command-line examples; it has one page.
        if(MOQ_BUILD_WASM_WT_MANAGED)
            add_subdirectory(examples/browser)
        endif()
    else()
        add_subdirectory(examples/service)
    endif()
endif()

if(UNIX AND MOQ_BUILD_EXAMPLES AND TARGET moq::relay AND TARGET moq::adapter-msquic-managed)
    add_subdirectory(examples/relay/simple-relay)
endif()

# -- C++ examples ---------------------------------------------------
if(MOQ_BUILD_TESTS AND MOQ_BUILD_CPP_BINDING AND MOQ_BUILD_EXAMPLES)
    enable_language(CXX)
    add_executable(local_publish_subscribe
        examples/cpp/local-publish-subscribe/main.cpp)
    target_link_libraries(local_publish_subscribe PRIVATE moq::cpp)
    add_test(NAME local_publish_subscribe COMMAND local_publish_subscribe)

    add_executable(local_relay
        examples/cpp/local-relay/main.cpp)
    target_link_libraries(local_relay PRIVATE moq::cpp)
    add_test(NAME local_relay COMMAND local_relay)
endif()

# -- Local media demo smoke test ------------------------------------
# Mirrors the examples/local-media build condition exactly (the demo
# binaries also need the playback pipeline).
if(MOQ_BUILD_TESTS AND MOQ_BUILD_EXAMPLES AND MOQ_BUILD_ADAPTER_PICOQUIC AND MOQ_BUILD_LOC AND MOQ_BUILD_MSF AND MOQ_BUILD_CMAF AND MOQ_BUILD_PLAYBACK)
    add_test(NAME local_media_demo
             COMMAND ${CMAKE_COMMAND} -E env bash
                     ${CMAKE_CURRENT_SOURCE_DIR}/scripts/run_local_media_demo.sh
                     ${CMAKE_CURRENT_BINARY_DIR} 1)
    set_tests_properties(local_media_demo PROPERTIES TIMEOUT 45)
endif()

# -- Boundary guard -------------------------------------------------
if(MOQ_BUILD_TESTS)
    add_test(NAME api_boundary
             COMMAND ${CMAKE_COMMAND} -E env bash
                     ${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_api_boundary.sh)
    add_test(NAME profile_boundary
             COMMAND ${CMAKE_COMMAND} -E env bash
                     ${CMAKE_CURRENT_SOURCE_DIR}/scripts/check_profile_boundary.sh)
endif()

# -- C++ Binding ----------------------------------------------------
if(MOQ_BUILD_CPP_BINDING)
    add_subdirectory(bindings/cpp)
endif()

# -- Rust binding ---------------------------------------------------
if(MOQ_BUILD_RUST_BINDING)
    add_subdirectory(bindings/rust)
endif()

# -- Benchmarks -----------------------------------------------------
if(MOQ_BUILD_BENCHMARKS)
    if(NOT MOQ_BUILD_SIM)
        message(FATAL_ERROR "MOQ_BUILD_BENCHMARKS=ON requires MOQ_BUILD_SIM=ON")
    endif()
    add_subdirectory(benchmarks)
endif()

# -- Fuzz -----------------------------------------------------------
if(MOQ_BUILD_FUZZ)
    add_subdirectory(fuzz)
endif()

# -- Build-tree export (for downstream consumption without install) -----
function(moq_write_build_tree_package)
export(EXPORT libmoq5Targets
    NAMESPACE moq::
    FILE ${CMAKE_CURRENT_BINARY_DIR}/libmoq5Targets.cmake)

configure_file(cmake/MoqWtquicApi.cmake MoqWtquicApi.cmake COPYONLY)
set(_build_tree_config "include(CMakeFindDependencyMacro)\ninclude(\"\${CMAKE_CURRENT_LIST_DIR}/MoqWtquicApi.cmake\")\n")
string(APPEND _build_tree_config
    "set(_LIBMOQ_ADAPTER_PICOQUIC_NEEDS_OPENSSL ${MOQ_ADAPTER_PICOQUIC_NEEDS_OPENSSL})\n"
    "macro(_libmoq_find_adapter_picoquic_deps)\n"
    "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/cmake\")\n"
    "  if(_LIBMOQ_ADAPTER_PICOQUIC_NEEDS_OPENSSL)\n"
    "    find_dependency(OpenSSL)\n"
    "  endif()\n")
if(_MOQ_PICOQUIC_SOURCE_ADDED)
    string(APPEND _build_tree_config
        "  find_dependency(Threads)\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoquicBuildTargets.cmake\")\n")
else()
    # Installed/imported SDK discovery keeps its existing package contract.
    string(APPEND _build_tree_config "  find_dependency(Picoquic)\n")
endif()
string(APPEND _build_tree_config "endmacro()\n")
string(APPEND _build_tree_config
    "include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5Targets.cmake\")\n")
if(MOQ_BUILD_ADAPTER_PICOQUIC)
    string(APPEND _build_tree_config
        "if(\"adapter-picoquic\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  _libmoq_find_adapter_picoquic_deps()\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-picoquic_FOUND TRUE)\n"
        "endif()\n")
    if(MOQ_BUILD_PQ_THREADED)
        string(APPEND _build_tree_config
            "if(\"adapter-picoquic-threaded\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
            "  if(NOT \${CMAKE_FIND_PACKAGE_NAME}_adapter-picoquic_FOUND)\n"
            "    _libmoq_find_adapter_picoquic_deps()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
            "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-picoquic_FOUND TRUE)\n"
            "  endif()\n"
            "  find_dependency(Threads)\n"
            "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterThreadedTargets.cmake\")\n"
            "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-picoquic-threaded_FOUND TRUE)\n"
            "endif()\n")
    endif()
endif()
if(MOQ_BUILD_ADAPTER_MVFST)
    string(APPEND _build_tree_config
        "if(\"adapter-mvfst\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  include(CheckLanguage)\n"
        "  check_language(CXX)\n"
        "  if(NOT CMAKE_CXX_COMPILER)\n"
        "    message(FATAL_ERROR \"adapter-mvfst requires a C++ compiler\")\n"
        "  endif()\n"
        "  enable_language(CXX)\n"
        "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake\")\n"
        "  include(\"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake/MoqMvfstBoostIcu.cmake\")\n"
        "  find_dependency(fmt CONFIG)\n"
        "  find_dependency(mvfst CONFIG)\n"
        "  moq_mvfst_patch_boost_icu_link_directories()\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterMvfstTargets.cmake\")\n"
        "  moq_mvfst_apply_boost_icu_link_directories(moq::adapter-mvfst)\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-mvfst_FOUND TRUE)\n"
        "endif()\n")
endif()
if(MOQ_BUILD_ADAPTER_PROXYGEN)
    string(APPEND _build_tree_config
        "if(\"adapter-proxygen-wt\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  include(CheckLanguage)\n"
        "  check_language(CXX)\n"
        "  if(NOT CMAKE_CXX_COMPILER)\n"
        "    message(FATAL_ERROR \"adapter-proxygen-wt requires a C++ compiler\")\n"
        "  endif()\n"
        "  enable_language(CXX)\n"
        "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake\")\n"
        "  find_dependency(proxygen CONFIG)\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-proxygen-wt_FOUND TRUE)\n"
        "endif()\n")
    # Managed proxygen WT facade: loads the attach target first (it links it).
    string(APPEND _build_tree_config
        "if(\"adapter-proxygen-wt-managed\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  include(CheckLanguage)\n"
        "  check_language(CXX)\n"
        "  if(NOT CMAKE_CXX_COMPILER)\n"
        "    message(FATAL_ERROR \"adapter-proxygen-wt-managed requires a C++ compiler\")\n"
        "  endif()\n"
        "  enable_language(CXX)\n"
        "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake\")\n"
        "  find_dependency(proxygen CONFIG)\n"
        "  if(NOT TARGET moq::adapter-proxygen-wt)\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtTargets.cmake\")\n"
        "  endif()\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtManagedTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-proxygen-wt-managed_FOUND TRUE)\n"
        "endif()\n")
endif()
# Build-tree resolution for the pico WT adapter component. The
# install-tree equivalent lives in cmake/libmoq5Config.cmake.in.
if(MOQ_BUILD_ADAPTER_PICO_WT)
    string(APPEND _build_tree_config
        "if(\"adapter-pico-wt\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  _libmoq_find_adapter_picoquic_deps()\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtAdapterTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-pico-wt_FOUND TRUE)\n"
        "endif()\n")
endif()
if(MOQ_BUILD_ADAPTER_WTQUIC)
    # Build trees are not relocatable, so the wtquic package location
    # this build resolved is baked as the default.
    string(APPEND _build_tree_config
        "if(\"adapter-wtquic\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  if(NOT wtquic_DIR)\n"
        "    set(wtquic_DIR \"${wtquic_DIR}\")\n"
        "  endif()\n"
        "  moq_wtquic_component_preflight(adapter-wtquic)\n"
        "  if(_libmoq_wt_api_ok)\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5WtquicAdapterTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-wtquic_FOUND TRUE)\n"
        "  endif()\n"
        "endif()\n")
    foreach(_backend network msquic)
        if(_backend STREQUAL "network")
            set(_wt_export Network)
        else()
            set(_wt_export Msquic)
        endif()
        string(APPEND _build_tree_config
            "if(\"adapter-wtquic-${_backend}-managed\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS AND EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5Wtquic${_wt_export}ManagedTargets.cmake\")\n"
            "  if(NOT wtquic_DIR)\n"
            "    set(wtquic_DIR \"${wtquic_DIR}\")\n"
            "  endif()\n"
            "  moq_wtquic_component_preflight(adapter-wtquic-${_backend}-managed)\n"
            "  if(_libmoq_wt_api_ok)\n"
            "    find_dependency(wtquic CONFIG COMPONENTS ${_backend})\n"
            "    if(\"${_backend}\" STREQUAL \"network\" AND ${_MOQ_WTQUIC_NETWORK_NEEDS_THREADS})\n"
            "      find_dependency(Threads)\n"
            "    endif()\n"
            "    if(NOT TARGET moq::adapter-wtquic)\n"
            "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5WtquicAdapterTargets.cmake\")\n"
            "    endif()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5Wtquic${_wt_export}ManagedTargets.cmake\")\n"
            "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-wtquic-${_backend}-managed_FOUND TRUE)\n"
            "  endif()\n"
            "endif()\n")
    endforeach()
endif()
if(MOQ_BUILD_ADAPTER_MSQUIC)
    # Build trees are not relocatable, so the MsQuic discovery this
    # build resolved is baked as the default (config-package dir when
    # one was found, checkout root otherwise).
    string(APPEND _build_tree_config
        "macro(_moq_find_msquic_buildtree)\n"
        "  if(NOT msquic_DIR AND NOT \"${msquic_DIR}\" STREQUAL \"\")\n"
        "    set(msquic_DIR \"${msquic_DIR}\")\n"
        "  endif()\n"
        "  if(NOT MOQ_MSQUIC_ROOT)\n"
        "    set(MOQ_MSQUIC_ROOT \"${MOQ_MSQUIC_ROOT}\")\n"
        "  endif()\n"
        "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/cmake\")\n"
        "  find_dependency(MsQuic)\n"
        "  if(${_MOQ_MSQUIC_ATTACH_NEEDS_THREADS})\n"
        "    find_dependency(Threads)\n"
        "  endif()\n"
        "endmacro()\n"
        "if(\"adapter-msquic\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  _moq_find_msquic_buildtree()\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5MsquicAdapterTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-msquic_FOUND TRUE)\n"
        "endif()\n")
endif()
if(MOQ_BUILD_MSQUIC_MANAGED)
    string(APPEND _build_tree_config
        "if(\"adapter-msquic-managed\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  if(NOT TARGET moq::adapter-msquic)\n"
        "    _moq_find_msquic_buildtree()\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5MsquicAdapterTargets.cmake\")\n"
        "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-msquic_FOUND TRUE)\n"
        "  endif()\n"
        "  find_dependency(Threads)\n"
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5MsquicManagedTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-msquic-managed_FOUND TRUE)\n"
        "endif()\n")
endif()
# Build-tree resolution for the pico WT managed component (build-tree
# only in 15b-1; install-tree wiring is 15b-2). Loads the attach adapter
# first if the consumer did not request it explicitly, mirroring the
# picoquic-threaded branch.
if(MOQ_BUILD_PICO_WT_MANAGED)
    string(APPEND _build_tree_config
        "if(\"adapter-pico-wt-managed\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  if(NOT \${CMAKE_FIND_PACKAGE_NAME}_adapter-pico-wt_FOUND\n"
        "     AND EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtAdapterTargets.cmake\")\n"
        "    _libmoq_find_adapter_picoquic_deps()\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtAdapterTargets.cmake\")\n"
        "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-pico-wt_FOUND TRUE)\n"
        "  endif()\n"
        "  if(NOT TARGET moq::adapter-picoquic\n"
        "     AND EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "    _libmoq_find_adapter_picoquic_deps()\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-picoquic_FOUND TRUE)\n"
        "  endif()\n"
        "  if(TARGET moq::adapter-pico-wt AND TARGET moq::adapter-picoquic)\n"
        "    find_dependency(Threads)\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtManagedTargets.cmake\")\n"
        "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-pico-wt-managed_FOUND TRUE)\n"
        "  else()\n"
        "    set(\${CMAKE_FIND_PACKAGE_NAME}_adapter-pico-wt-managed_FOUND FALSE)\n"
        "  endif()\n"
        "endif()\n")
endif()
# Build-tree resolution for the service component (endpoint + media tier).
# Mirrors cmake/libmoq5Config.cmake.in: load whichever managed facades were
# built before the service target (its static interface carries them).
if(MOQ_BUILD_SERVICE)
    string(APPEND _build_tree_config
        "if(\"service\" IN_LIST \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
        "  if(NOT wtquic_DIR AND \"${MOQ_BUILD_ADAPTER_WTQUIC}\")\n"
        "    set(wtquic_DIR \"${wtquic_DIR}\")\n"
        "  endif()\n"
        "  moq_wtquic_component_preflight(service)\n"
        "  if(_libmoq_wt_api_ok)\n"
        "  find_dependency(Threads)\n"
        "  list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/cmake\")\n"
        "  if(NOT TARGET moq::adapter-picoquic-threaded AND\n"
        "     EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterThreadedTargets.cmake\")\n"
        "    if(NOT TARGET moq::adapter-picoquic AND\n"
        "       EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "      _libmoq_find_adapter_picoquic_deps()\n"
        "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "    endif()\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterThreadedTargets.cmake\")\n"
        "  endif()\n"
        "  if(NOT TARGET moq::adapter-pico-wt-managed AND\n"
        "     EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtManagedTargets.cmake\")\n"
        "    if(NOT TARGET moq::adapter-pico-wt AND\n"
        "       EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtAdapterTargets.cmake\")\n"
        "      _libmoq_find_adapter_picoquic_deps()\n"
        "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtAdapterTargets.cmake\")\n"
        "    endif()\n"
        "    if(NOT TARGET moq::adapter-picoquic AND\n"
        "       EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "      _libmoq_find_adapter_picoquic_deps()\n"
        "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterTargets.cmake\")\n"
        "    endif()\n"
        "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5PicoWtManagedTargets.cmake\")\n"
        "  endif()\n")
    if(MOQ_BUILD_ADAPTER_MVFST)
        # RAW_QUIC-over-mvfst facade (C++/folly/fizz); CMake-only (no .pc).
        string(APPEND _build_tree_config
            "  if(NOT TARGET moq::adapter-mvfst AND\n"
            "     EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterMvfstTargets.cmake\")\n"
            "    include(CheckLanguage)\n"
            "    check_language(CXX)\n"
            "    if(NOT CMAKE_CXX_COMPILER)\n"
            "      message(FATAL_ERROR\n"
            "        \"libmoq service was built with the mvfst backend; \"\n"
            "        \"linking it requires a C++ compiler\")\n"
            "    endif()\n"
            "    enable_language(CXX)\n"
            "    list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake\")\n"
            "    include(\"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake/MoqMvfstBoostIcu.cmake\")\n"
            "    find_dependency(fmt CONFIG)\n"
            "    find_dependency(mvfst CONFIG)\n"
            "    moq_mvfst_patch_boost_icu_link_directories()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterMvfstTargets.cmake\")\n"
            "    moq_mvfst_apply_boost_icu_link_directories(moq::adapter-mvfst)\n"
            "  endif()\n")
    endif()
    if(MOQ_BUILD_ADAPTER_PROXYGEN)
        # WEBTRANSPORT-over-proxygen facade (C++/folly/fizz); CMake-only (no .pc).
        # The managed target links the attach target, so load that first.
        string(APPEND _build_tree_config
            "  if(NOT TARGET moq::adapter-proxygen-wt-managed AND\n"
            "     EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtManagedTargets.cmake\")\n"
            "    include(CheckLanguage)\n"
            "    check_language(CXX)\n"
            "    if(NOT CMAKE_CXX_COMPILER)\n"
            "      message(FATAL_ERROR\n"
            "        \"libmoq service was built with the proxygen backend; \"\n"
            "        \"linking it requires a C++ compiler\")\n"
            "    endif()\n"
            "    enable_language(CXX)\n"
            "    list(APPEND CMAKE_MODULE_PATH \"${CMAKE_CURRENT_SOURCE_DIR}/adapters/mvfst/cmake\")\n"
            "    find_dependency(proxygen CONFIG)\n"
            "    if(NOT TARGET moq::adapter-proxygen-wt)\n"
            "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtTargets.cmake\")\n"
            "    endif()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5AdapterProxygenWtManagedTargets.cmake\")\n"
            "  endif()\n")
    endif()
    foreach(_backend network msquic)
        if(_backend STREQUAL "network")
            set(_wt_export Network)
        else()
            set(_wt_export Msquic)
        endif()
        string(APPEND _build_tree_config
            "  if(EXISTS \"\${CMAKE_CURRENT_LIST_DIR}/libmoq5Wtquic${_wt_export}ManagedTargets.cmake\")\n"
            "    find_dependency(wtquic CONFIG COMPONENTS ${_backend})\n"
            "    if(NOT TARGET moq::adapter-wtquic)\n"
            "      include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5WtquicAdapterTargets.cmake\")\n"
            "    endif()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5Wtquic${_wt_export}ManagedTargets.cmake\")\n"
            "  endif()\n")
    endforeach()
    if(MOQ_BUILD_MSQUIC_MANAGED)
        string(APPEND _build_tree_config
            "  if(NOT TARGET moq::adapter-msquic)\n"
            "    _moq_find_msquic_buildtree()\n"
            "    include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5MsquicAdapterTargets.cmake\")\n"
            "  endif()\n"
            "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5MsquicManagedTargets.cmake\")\n")
    endif()
    string(APPEND _build_tree_config
        "  include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5ServiceTargets.cmake\")\n"
        "  set(\${CMAKE_FIND_PACKAGE_NAME}_service_FOUND TRUE)\n"
        "  endif()\n"
        "endif()\n")
endif()
if(MOQ_BUILD_RELAY_CORE)
    export(EXPORT libmoq5RelayCoreTargets NAMESPACE moq::
        FILE ${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayCoreTargets.cmake)
endif()
if(MOQ_BUILD_RELAY_RUNTIME)
    export(EXPORT libmoq5RelayTargets NAMESPACE moq::
        FILE ${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayTargets.cmake)
endif()
configure_file(cmake/libmoq5RelayComponents.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayComponents.cmake @ONLY)
string(APPEND _build_tree_config
    "include(\"\${CMAKE_CURRENT_LIST_DIR}/libmoq5RelayComponents.cmake\")\n")
string(APPEND _build_tree_config
    "foreach(_libmoq_comp IN LISTS \${CMAKE_FIND_PACKAGE_NAME}_FIND_COMPONENTS)\n"
    "  if(NOT \${CMAKE_FIND_PACKAGE_NAME}_\${_libmoq_comp}_FOUND)\n"
    "    if(\${CMAKE_FIND_PACKAGE_NAME}_FIND_REQUIRED_\${_libmoq_comp})\n"
    "      set(\${CMAKE_FIND_PACKAGE_NAME}_FOUND FALSE)\n"
    "      if(NOT \${CMAKE_FIND_PACKAGE_NAME}_NOT_FOUND_MESSAGE)\n"
    "        set(\${CMAKE_FIND_PACKAGE_NAME}_NOT_FOUND_MESSAGE \"Required component '\${_libmoq_comp}' not found\")\n"
    "      endif()\n"
    "    endif()\n"
    "  endif()\n"
    "endforeach()\n")
file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/libmoq5Config.cmake
    "${_build_tree_config}")
endfunction()
if(MOQ_BUILD_PACKAGE_EXPORTS)
    moq_write_build_tree_package()
else()
    # Stop advertising a prior ON generation when this build tree is reused.
    # These are exact LibMoQ-owned outputs, not foreign package files.
    file(REMOVE
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5Config.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5ConfigVersion.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/cmake-install/libmoq5Config.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5Targets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5ServiceTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5AdapterTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5AdapterThreadedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5PicoWtAdapterTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5PicoWtManagedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5WtquicAdapterTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5WtquicNetworkManagedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5WtquicMsquicManagedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5MsquicAdapterTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5MsquicManagedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5AdapterMvfstTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5AdapterProxygenWtTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5AdapterProxygenWtManagedTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayCoreTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayTargets.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5RelayComponents.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/MoqWtquicApi.cmake"
        "${CMAKE_CURRENT_BINARY_DIR}/libmoq5PicoquicBuildTargets.cmake")
endif()
