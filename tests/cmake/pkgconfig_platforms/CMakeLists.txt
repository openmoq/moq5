# Driver for PkgConfigPlatformsTest.cmake: the pkg-config flags
# cmake/MoqPicoquicPkgConfig.cmake and cmake/MoqTierPkgConfig.cmake write for
# an MSVC, a MinGW, a Linux and a macOS build, on synthetic targets linked the
# way the real configure links them (no compiler). Each platform is modeled
# on the host by the variables CMake's platform modules set; this is not a
# native Windows build.
cmake_minimum_required(VERSION 3.20)
project(pkgconfig_platforms NONE)
# FindOpenSSL here reports the libraries each model names.
list(PREPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}")
include("${MOQ_SOURCE_DIR}/cmake/MoqTierPkgConfig.cmake")
include("${MOQ_SOURCE_DIR}/cmake/MoqPicoquicPkgConfig.cmake")

function(expect what got want)
    if(NOT "${got}" STREQUAL "${want}")
        message(FATAL_ERROR "${what}: got [${got}], want [${want}]")
    endif()
    message(STATUS "ok ${what}: [${got}]")
endfunction()

# The platform switches and library naming of Platform/Windows.cmake (MSVC),
# Platform/Windows-GNU.cmake (MinGW), Platform/Linux.cmake and
# Platform/Darwin.cmake.
macro(model platform)
    set(WIN32 "")
    set(MINGW "")
    set(MSVC "")
    set(CMAKE_EXTRA_SHARED_LIBRARY_SUFFIXES "")
    if("${platform}" STREQUAL "msvc")
        set(WIN32 1)
        set(MSVC 1)
        set(CMAKE_IMPORT_LIBRARY_PREFIX "")
        set(CMAKE_IMPORT_LIBRARY_SUFFIX ".lib")
        set(CMAKE_STATIC_LIBRARY_PREFIX "")
        set(CMAKE_STATIC_LIBRARY_SUFFIX ".lib")
        set(CMAKE_SHARED_LIBRARY_PREFIX "")
        set(CMAKE_SHARED_LIBRARY_SUFFIX ".dll")
    elseif("${platform}" STREQUAL "mingw")
        set(WIN32 1)
        set(MINGW 1)
        set(CMAKE_IMPORT_LIBRARY_PREFIX "lib")
        set(CMAKE_IMPORT_LIBRARY_SUFFIX ".dll.a")
        set(CMAKE_STATIC_LIBRARY_PREFIX "lib")
        set(CMAKE_STATIC_LIBRARY_SUFFIX ".a")
        set(CMAKE_SHARED_LIBRARY_PREFIX "lib")
        set(CMAKE_SHARED_LIBRARY_SUFFIX ".dll")
    elseif("${platform}" STREQUAL "linux")
        set(CMAKE_IMPORT_LIBRARY_PREFIX "")
        set(CMAKE_IMPORT_LIBRARY_SUFFIX "")
        set(CMAKE_STATIC_LIBRARY_PREFIX "lib")
        set(CMAKE_STATIC_LIBRARY_SUFFIX ".a")
        set(CMAKE_SHARED_LIBRARY_PREFIX "lib")
        set(CMAKE_SHARED_LIBRARY_SUFFIX ".so")
    elseif("${platform}" STREQUAL "darwin")
        set(CMAKE_IMPORT_LIBRARY_PREFIX "")
        set(CMAKE_IMPORT_LIBRARY_SUFFIX "")
        set(CMAKE_STATIC_LIBRARY_PREFIX "lib")
        set(CMAKE_STATIC_LIBRARY_SUFFIX ".a")
        set(CMAKE_SHARED_LIBRARY_PREFIX "lib")
        set(CMAKE_SHARED_LIBRARY_SUFFIX ".dylib")
        set(CMAKE_EXTRA_SHARED_LIBRARY_SUFFIXES ".tbd" ".so")
    else()
        message(FATAL_ERROR "no model ${platform}")
    endif()
endmacro()

# 1. The -l name of an OpenSSL library file on each platform.
function(link_names)
    model(msvc)
    _moq_pc_link_name("C:/vcpkg/installed/x64-windows-static/lib/libssl.lib" ssl n)
    expect("msvc libssl.lib" "${n}" "libssl")
    _moq_pc_link_name("C:/OpenSSL/lib/VC/x64/MT/libcrypto_static.lib" crypto n)
    expect("msvc libcrypto_static.lib" "${n}" "libcrypto_static")
    _moq_pc_link_name("optimized;C:/v/lib/libssl.lib;debug;C:/v/debug/lib/libssld.lib" ssl n)
    expect("msvc per-configuration pair" "${n}" "libssl")
    _moq_pc_link_name("" ssl n)
    expect("msvc not found" "${n}" "ssl")
    model(mingw)
    _moq_pc_link_name("C:/msys64/mingw64/lib/libssl.dll.a" ssl n)
    expect("mingw libssl.dll.a" "${n}" "ssl")
    _moq_pc_link_name("C:/msys64/mingw64/lib/libcrypto.a" crypto n)
    expect("mingw libcrypto.a" "${n}" "crypto")
    model(linux)
    _moq_pc_link_name("/usr/lib/x86_64-linux-gnu/libssl.so" ssl n)
    expect("linux libssl.so" "${n}" "ssl")
    _moq_pc_link_name("/opt/ssl/lib64/libcrypto.a" crypto n)
    expect("linux libcrypto.a" "${n}" "crypto")
    _moq_pc_link_name("/usr/lib/libssl.so.3" ssl n)
    expect("linux versioned file" "${n}" "ssl")
    model(darwin)
    _moq_pc_link_name("/opt/homebrew/opt/openssl@3/lib/libcrypto.dylib" crypto n)
    expect("darwin libcrypto.dylib" "${n}" "crypto")
    _moq_pc_link_name("/sdk/usr/lib/libssl.tbd" ssl n)
    expect("darwin libssl.tbd" "${n}" "ssl")
endfunction()
link_names()

# 2. The definitions a static or shared build's consumer compiles with.
function(static_cflags)
    foreach(platform msvc mingw linux darwin)
        model(${platform})
        foreach(shared OFF ON)
            set(BUILD_SHARED_LIBS ${shared})
            moq_pkgconfig_static_cflags(d)
            set(want "")
            if(platform MATCHES "^(msvc|mingw)$" AND NOT shared)
                set(want " -DMOQ_STATIC")
            endif()
            expect("${platform} shared=${shared} cflags" "${d}" "${want}")
        endforeach()
    endforeach()
endfunction()
static_cflags()

# 3. The whole closure. The targets carry what the real configure links:
#    picoquic-core (built here from source) links Threads, picotls by path,
#    OpenSSL privately, and on Windows the system libraries FindPicoquic adds;
#    the picoquic adapter links OpenSSL and, on Windows, crypt32.
add_library(Threads::Threads INTERFACE IMPORTED)
add_library(OpenSSL::Crypto INTERFACE IMPORTED)
add_library(OpenSSL::SSL INTERFACE IMPORTED)
set_property(TARGET OpenSSL::SSL PROPERTY INTERFACE_LINK_LIBRARIES OpenSSL::Crypto)
add_library(picoquic-core INTERFACE)
add_library(picoquic::picoquic-core ALIAS picoquic-core)
add_library(picoquic-log INTERFACE)
add_library(picoquic::picoquic-log ALIAS picoquic-log)
add_library(moq-adapter-picoquic INTERFACE)
add_library(moq::adapter-picoquic ALIAS moq-adapter-picoquic)
add_library(moq-adapter-picoquic-threaded INTERFACE)
set_property(TARGET moq-adapter-picoquic-threaded PROPERTY
    INTERFACE_LINK_LIBRARIES moq::adapter-picoquic Threads::Threads)
add_library(moq-adapter-pico-wt INTERFACE)
set_property(TARGET moq-adapter-pico-wt PROPERTY
    INTERFACE_LINK_LIBRARIES moq::core picoquic::picoquic-core)

# <ssl> and <crypto> as FindOpenSSL reports them ("" for no OpenSSL).
function(link_like platform ssl crypto)
    set(core Threads::Threads "/pt/libpicotls-core.a")
    set(adapter moq::core picoquic::picoquic-core)
    if(crypto)
        _moq_pc_release_library("${crypto}" crypto_lib)
        list(APPEND core "$<LINK_ONLY:${crypto_lib}>")
        list(APPEND adapter OpenSSL::SSL OpenSSL::Crypto)
    endif()
    if(platform MATCHES "^(msvc|mingw)$")
        list(APPEND core ws2_32 bcrypt)
        if(crypto)
            list(APPEND adapter crypt32)
        endif()
    endif()
    set_property(TARGET picoquic-core PROPERTY INTERFACE_LINK_LIBRARIES "${core}")
    set_property(TARGET moq-adapter-picoquic PROPERTY INTERFACE_LINK_LIBRARIES "${adapter}")
endfunction()

# The closure libmoq5.pc (picoquic adapters) or libmoq5-pico-wt.pc
# (WITH_LOG) writes for <platform> with OpenSSL <ssl>/<crypto>.
function(closure out_var platform ssl crypto)
    model(${platform})
    set(MOQ_PTLS_LIB_DIR "/pt")
    set(WITH_OPENSSL OFF)
    if(crypto)
        set(WITH_OPENSSL ON)
    endif()
    set(MODEL_OPENSSL_SSL "${ssl}")
    set(MODEL_OPENSSL_CRYPTO "${crypto}")
    link_like(${platform} "${ssl}" "${crypto}")
    moq_picoquic_pkgconfig_libs(libs ${ARGN})
    set(${out_var} "${libs}" PARENT_SCOPE)
endfunction()

set(archives "-lpicoquic-core -L/pt -lpicotls-openssl -lpicotls-core -lpicotls-minicrypto")
set(adapters TARGETS moq-adapter-picoquic-threaded moq-adapter-picoquic)

# MSVC with vcpkg's static OpenSSL: the libraries by their file names, then
# the system libraries picoquic, picotls, the adapter and OpenSSL call.
set(vcpkg "C:/vcpkg/installed/x64-windows-static/lib")
closure(l msvc "${vcpkg}/libssl.lib" "${vcpkg}/libcrypto.lib" ${adapters})
expect("msvc vcpkg libmoq5" "${l}"
    "${archives} -L${vcpkg} -llibssl -llibcrypto -lws2_32 -lbcrypt -lcrypt32 -lgdi32 -ladvapi32 -luser32")
closure(l msvc "${vcpkg}/libssl.lib" "${vcpkg}/libcrypto.lib" WITH_LOG TARGETS moq-adapter-pico-wt)
expect("msvc vcpkg libmoq5-pico-wt" "${l}"
    "-lpicoquic-log ${archives} -L${vcpkg} -llibssl -llibcrypto -lws2_32 -lbcrypt -lgdi32 -ladvapi32 -lcrypt32 -luser32")
# A debug and a release OpenSSL found together: the release one is named.
closure(l msvc "optimized;${vcpkg}/libssl.lib;debug;C:/d/lib/libssl.lib"
    "optimized;${vcpkg}/libcrypto.lib;debug;C:/d/lib/libcrypto.lib" ${adapters})
expect("msvc per-configuration OpenSSL" "${l}"
    "${archives} -L${vcpkg} -llibssl -llibcrypto -lws2_32 -lbcrypt -lcrypt32 -lgdi32 -ladvapi32 -luser32")

# MinGW (MSYS2): -lssl -lcrypto, and the libraries the compiler driver does
# not already link.
set(msys "C:/msys64/mingw64/lib")
closure(l mingw "${msys}/libssl.dll.a" "${msys}/libcrypto.dll.a" ${adapters})
expect("mingw libmoq5" "${l}"
    "${archives} -L${msys} -lssl -lcrypto -lws2_32 -lbcrypt -lcrypt32 -lgdi32")

# Windows without OpenSSL: Winsock and BCrypt only.
closure(l msvc "" "" ${adapters})
expect("msvc minicrypto libmoq5" "${l}"
    "-lpicoquic-core -L/pt -lpicotls-core -lpicotls-minicrypto -lws2_32 -lbcrypt")

# Linux and macOS: the flags these files have always carried.
closure(l linux "/usr/lib/x86_64-linux-gnu/libssl.so" "/usr/lib/x86_64-linux-gnu/libcrypto.so" ${adapters})
expect("linux libmoq5" "${l}"
    "${archives} -L/usr/lib/x86_64-linux-gnu -lssl -lcrypto -lpthread")
set(brew "/opt/homebrew/opt/openssl@3/lib")
closure(l darwin "${brew}/libssl.dylib" "${brew}/libcrypto.dylib" WITH_LOG TARGETS moq-adapter-pico-wt)
expect("darwin libmoq5-pico-wt" "${l}"
    "-lpicoquic-log ${archives} -L${brew} -lssl -lcrypto -lpthread")
closure(l linux "" "" ${adapters})
expect("linux minicrypto libmoq5" "${l}"
    "-lpicoquic-core -L/pt -lpicotls-core -lpicotls-minicrypto -lpthread")
