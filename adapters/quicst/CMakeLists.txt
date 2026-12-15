# MoQ on quicst (https://github.com/mondain/quicst), over raw QUIC or
# WebTransport: a client facade over quicst's C API. Opt-in (MOQ_BUILD_QUICST_MANAGED); picoquic stays
# the default. The quicst library is found through MOQ_QUICST_ROOT (a checkout,
# header under crates/quic-capi/include, library under target/release) and is
# built with cargo at configure time when it is missing.
find_package(Threads REQUIRED)

set(MOQ_QUICST_ROOT "" CACHE PATH "quicst checkout (crates/quic-capi/include, target/release)")
if(NOT MOQ_QUICST_ROOT)
    message(FATAL_ERROR "MOQ_BUILD_QUICST_MANAGED=ON needs -DMOQ_QUICST_ROOT=<quicst checkout>")
endif()
set(_quicst_inc "${MOQ_QUICST_ROOT}/crates/quic-capi/include")
set(_quicst_lib_dir "${MOQ_QUICST_ROOT}/target/release")
find_library(MOQ_QUICST_LIBRARY quicst PATHS "${_quicst_lib_dir}" NO_DEFAULT_PATH)
if(NOT MOQ_QUICST_LIBRARY)
    find_program(_cargo cargo)
    if(NOT _cargo)
        message(FATAL_ERROR "the quicst library was not found under ${_quicst_lib_dir} and cargo is not available to build it")
    endif()
    # The package that builds libquicst: quicst-clib from quicst 0.4.0, quic-capi before it.
    if(EXISTS "${MOQ_QUICST_ROOT}/crates/quic-clib")
        set(_quicst_package quicst-clib)
    else()
        set(_quicst_package quic-capi)
    endif()
    message(STATUS "quicst: building the C library with cargo (${_quicst_package})")
    execute_process(COMMAND "${_cargo}" build --release -p ${_quicst_package}
        WORKING_DIRECTORY "${MOQ_QUICST_ROOT}" RESULT_VARIABLE _cargo_rc)
    if(NOT _cargo_rc EQUAL 0)
        message(FATAL_ERROR "cargo build of ${_quicst_package} failed")
    endif()
    unset(MOQ_QUICST_LIBRARY CACHE)
    # quic_capi is the name a checkout up to quicst 0.2.1 builds.
    find_library(MOQ_QUICST_LIBRARY NAMES quicst quic_capi PATHS "${_quicst_lib_dir}" NO_DEFAULT_PATH REQUIRED)
endif()
message(STATUS "quicst: ${MOQ_QUICST_LIBRARY}")

add_library(quicst::capi SHARED IMPORTED GLOBAL)
set_target_properties(quicst::capi PROPERTIES
    IMPORTED_NO_SONAME TRUE
    IMPORTED_LOCATION "${MOQ_QUICST_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${_quicst_inc}")

add_library(moq-adapter-quicst-managed quicst_managed.c)
add_library(moq::adapter-quicst-managed ALIAS moq-adapter-quicst-managed)
target_include_directories(moq-adapter-quicst-managed
    PUBLIC $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    PRIVATE ${PROJECT_SOURCE_DIR}/adapters/common)
target_link_libraries(moq-adapter-quicst-managed
    PUBLIC moq::core
    PRIVATE quicst::capi Threads::Threads)
set_target_properties(moq-adapter-quicst-managed PROPERTIES
    C_VISIBILITY_PRESET hidden
    POSITION_INDEPENDENT_CODE ON)
target_compile_definitions(moq-adapter-quicst-managed PRIVATE MOQ_BUILDING)
if(CMAKE_C_COMPILER_ID MATCHES "Clang|GNU")
    target_compile_options(moq-adapter-quicst-managed PRIVATE
        -Wall -Wextra -Wpedantic
        $<$<BOOL:${MOQ_WARNINGS_AS_ERRORS}>:-Werror>)
endif()
# Consumers link the quicst library too (the build tree gets its directory as
# an rpath from the imported shared library).
target_link_libraries(moq-adapter-quicst-managed INTERFACE quicst::capi)

include("${PROJECT_SOURCE_DIR}/cmake/MoqComponentExports.cmake")
moq_export_component(moq-adapter-quicst-managed adapter-quicst-managed
    libmoqQuicstManagedTargets)
install(FILES include/moq/quicst_managed.h
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/moq)

if(MOQ_BUILD_TESTS)
    find_program(MOQ_OPENSSL openssl)
    if(MOQ_OPENSSL AND NOT WIN32)
        add_executable(test_quicst_listener tests/test_quicst_listener.c)
        target_link_libraries(test_quicst_listener PRIVATE
            moq-adapter-quicst-managed moq::core Threads::Threads)
        add_test(NAME quicst_listener_gen_certs
            COMMAND ${MOQ_OPENSSL} req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1
                -nodes -days 30 -subj /CN=localhost
                -addext subjectAltName=DNS:localhost
                -addext basicConstraints=critical,CA:FALSE
                -keyout ${CMAKE_CURRENT_BINARY_DIR}/listener_key.pem
                -out ${CMAKE_CURRENT_BINARY_DIR}/listener_cert.pem)
        set_tests_properties(quicst_listener_gen_certs PROPERTIES
            FIXTURES_SETUP quicst_listener_certs LABELS "network;quicst")
        add_test(NAME quicst_listener
            COMMAND test_quicst_listener
                ${CMAKE_CURRENT_BINARY_DIR}/listener_cert.pem
                ${CMAKE_CURRENT_BINARY_DIR}/listener_key.pem)
        set_tests_properties(quicst_listener PROPERTIES
            FIXTURES_REQUIRED quicst_listener_certs
            LABELS "network;quicst" TIMEOUT 60)
    endif()
endif()
