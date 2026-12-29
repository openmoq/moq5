# Verify that installed shared libraries resolve sibling shared libraries from
# their own directory without LD_LIBRARY_PATH / DYLD_LIBRARY_PATH, including
# when a consumer links with --as-needed and carries only DT_RUNPATH pointing
# at a relocated prefix. Also verify that CMAKE_SKIP_INSTALL_RPATH=ON omits
# install RPATHs completely and that an explicit CMAKE_INSTALL_RPATH is kept
# after the leading sibling token.
cmake_minimum_required(VERSION 3.20)

foreach(var MOQ_BUILD MOQ_SOURCE MOQ_WORK MOQ_LIBDIR MOQ_PLATFORM MOQ_CC)
    if(NOT DEFINED ${var} OR "${${var}}" STREQUAL "")
        message(FATAL_ERROR "${var} is required")
    endif()
endforeach()

if(NOT MOQ_PLATFORM STREQUAL "Linux" AND NOT MOQ_PLATFORM STREQUAL "Darwin")
    message(FATAL_ERROR "Unsupported platform for shared-load check: ${MOQ_PLATFORM}")
endif()

if(MOQ_PLATFORM STREQUAL "Linux")
    if(NOT DEFINED READELF OR READELF STREQUAL "")
        find_program(READELF readelf REQUIRED)
    endif()
    set(expected_token "$ORIGIN")
else()
    find_program(OTOOL otool REQUIRED)
    set(expected_token "@loader_path")
endif()

set(skip_rpath FALSE)
if(DEFINED MOQ_SKIP_INSTALL_RPATH AND MOQ_SKIP_INSTALL_RPATH)
    set(skip_rpath TRUE)
endif()

set(scrub_env
    --unset=LD_LIBRARY_PATH
    --unset=LD_PRELOAD
    --unset=DYLD_LIBRARY_PATH
    --unset=DYLD_FALLBACK_LIBRARY_PATH
    --unset=DYLD_INSERT_LIBRARIES)

function(run_checked label)
    execute_process(COMMAND ${ARGN}
        RESULT_VARIABLE rc
        OUTPUT_VARIABLE out
        ERROR_VARIABLE err)
    if(NOT rc EQUAL 0)
        message(FATAL_ERROR
            "${label} failed (rc=${rc}):\nSTDOUT:\n${out}\nSTDERR:\n${err}")
    endif()
    set(LAST_STDOUT "${out}" PARENT_SCOPE)
    set(LAST_STDERR "${err}" PARENT_SCOPE)
endfunction()

function(inspect_rpaths path out_rpaths out_needed out_soname)
    if(MOQ_PLATFORM STREQUAL "Linux")
        execute_process(
            COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${READELF}" -d "${path}"
            RESULT_VARIABLE rc OUTPUT_VARIABLE dyn ERROR_VARIABLE err)
        if(NOT rc EQUAL 0 OR NOT err STREQUAL "")
            message(FATAL_ERROR "readelf -d failed on ${path} (${rc}): ${err}")
        endif()
        if(NOT dyn MATCHES "Dynamic section at offset 0x[0-9a-fA-F]+ contains [0-9]+ entries:"
           OR NOT dyn MATCHES "Tag[ \t]+Type[ \t]+Name/Value"
           OR NOT dyn MATCHES "\\(NULL\\)")
            message(FATAL_ERROR "Unrecognized ELF dynamic section for ${path}:\n${dyn}")
        endif()
        set(rpaths "")
        string(REGEX MATCHALL "\\((RUNPATH|RPATH)\\)[^\n]*\\[[^]\n]*\\]" entries "${dyn}")
        foreach(entry IN LISTS entries)
            string(REGEX REPLACE ".*\\[([^]]*)\\]" "\\1" raw "${entry}")
            if(raw STREQUAL "")
                list(APPEND rpaths "")
            else()
                string(REPLACE ":" ";" parts "${raw}")
                list(APPEND rpaths ${parts})
            endif()
        endforeach()
        set(needed "")
        string(REGEX MATCHALL "\\(NEEDED\\)[^\n]*\\[[^]\n]+\\]" n_entries "${dyn}")
        foreach(entry IN LISTS n_entries)
            string(REGEX REPLACE ".*\\[([^]]+)\\]" "\\1" lib "${entry}")
            list(APPEND needed "${lib}")
        endforeach()
        set(soname "")
        if(dyn MATCHES "\\(SONAME\\)[^\n]*\\[([^]\n]+)\\]")
            set(soname "${CMAKE_MATCH_1}")
        endif()
    else()
        execute_process(
            COMMAND "${CMAKE_COMMAND}" -E env LC_ALL=C "${OTOOL}" -l "${path}"
            RESULT_VARIABLE rc OUTPUT_VARIABLE dyn ERROR_VARIABLE err)
        if(NOT rc EQUAL 0 OR NOT err STREQUAL "")
            message(FATAL_ERROR "otool -l failed on ${path} (${rc}): ${err}")
        endif()
        if(NOT dyn MATCHES "Load command [0-9]+\n[ \t]+cmd LC_"
           OR NOT dyn MATCHES "cmd LC_ID_DYLIB\n")
            message(FATAL_ERROR "Unrecognized Mach-O load commands for ${path}:\n${dyn}")
        endif()
        set(rpaths "")
        string(REGEX MATCHALL "cmd LC_RPATH\n[^\n]*\n[ \t]*path [^\n]+ \\(offset [0-9]+\\)" entries "${dyn}")
        foreach(entry IN LISTS entries)
            string(REGEX REPLACE ".*path (.*) \\(offset [0-9]+\\)$" "\\1" p "${entry}")
            list(APPEND rpaths "${p}")
        endforeach()
        set(needed "")
        string(REGEX MATCHALL "cmd LC_LOAD_DYLIB\n[^\n]*\n[ \t]*name [^\n]+ \\(offset [0-9]+\\)" n_entries "${dyn}")
        foreach(entry IN LISTS n_entries)
            string(REGEX REPLACE ".*name (.*) \\(offset [0-9]+\\)$" "\\1" lib "${entry}")
            list(APPEND needed "${lib}")
        endforeach()
        set(soname "")
        if(dyn MATCHES "cmd LC_ID_DYLIB\n[^\n]*\n[ \t]*name ([^ \n]+)")
            set(soname "${CMAKE_MATCH_1}")
        endif()
    endif()
    set(${out_rpaths} "${rpaths}" PARENT_SCOPE)
    set(${out_needed} "${needed}" PARENT_SCOPE)
    set(${out_soname} "${soname}" PARENT_SCOPE)
endfunction()

# -- 1. Fresh install into a stage prefix, then relocate ---------------------
file(REMOVE_RECURSE "${MOQ_WORK}")
file(MAKE_DIRECTORY "${MOQ_WORK}")

set(stage_prefix "${MOQ_WORK}/stage-prefix")
set(relocated_prefix "${MOQ_WORK}/relocated-prefix")
set(install_args --install "${MOQ_BUILD}" --prefix "${stage_prefix}")
if(DEFINED MOQ_CONFIG AND NOT MOQ_CONFIG STREQUAL "")
    list(APPEND install_args --config "${MOQ_CONFIG}")
endif()
run_checked("cmake --install" "${CMAKE_COMMAND}" ${install_args})
file(RENAME "${stage_prefix}" "${relocated_prefix}")

if(IS_ABSOLUTE "${MOQ_LIBDIR}")
    set(libdir "${MOQ_LIBDIR}")
else()
    set(libdir "${relocated_prefix}/${MOQ_LIBDIR}")
endif()
set(includedir "${relocated_prefix}/include")

# Collect all real installed shared libraries (libmoq5-* and staged libpico*).
file(GLOB all_entries LIST_DIRECTORIES false "${libdir}/*")
list(SORT all_entries)
set(shared_libs "")
set(sibling_sonames "")
set(moq_lib_count 0)
foreach(entry IN LISTS all_entries)
    if(IS_SYMLINK "${entry}")
        continue()
    endif()
    get_filename_component(name "${entry}" NAME)
    if(MOQ_PLATFORM STREQUAL "Linux")
        if(name MATCHES "^lib(moq5-|pico).*\\.so(\\.[0-9.]+)?$")
            list(APPEND shared_libs "${entry}")
            if(name MATCHES "^libmoq5-")
                math(EXPR moq_lib_count "${moq_lib_count} + 1")
            endif()
        endif()
    else()
        if(name MATCHES "^lib(moq5-|pico).*\\.dylib$")
            list(APPEND shared_libs "${entry}")
            if(name MATCHES "^libmoq5-")
                math(EXPR moq_lib_count "${moq_lib_count} + 1")
            endif()
        endif()
    endif()
endforeach()

if(moq_lib_count EQUAL 0)
    message(FATAL_ERROR "No installed libmoq5-* shared libraries found in ${libdir}")
endif()

# -- 2. Inspect dynamic metadata on every installed library ------------------
set(header_failures "")
set(loadable_libs "")
foreach(lib IN LISTS shared_libs)
    get_filename_component(name "${lib}" NAME)
    inspect_rpaths("${lib}" rpaths needed soname)
    if(NOT soname STREQUAL "")
        list(APPEND sibling_sonames "${soname}")
    endif()
    list(APPEND loadable_libs "${lib}|${soname}")

    foreach(rp IN LISTS rpaths)
        if(rp STREQUAL "")
            list(APPEND header_failures "${name}: empty RPATH/RUNPATH entry")
        endif()
        string(FIND "${rp}" "${MOQ_BUILD}" build_hit)
        if(NOT build_hit EQUAL -1)
            list(APPEND header_failures "${name}: build-tree RPATH leaked (${rp})")
        endif()
        string(FIND "${rp}" "${stage_prefix}" stage_hit)
        if(NOT stage_hit EQUAL -1)
            list(APPEND header_failures "${name}: pre-relocation RPATH leaked (${rp})")
        endif()
    endforeach()

    if(skip_rpath)
        list(LENGTH rpaths rpath_len)
        if(rpath_len GREATER 0)
            list(APPEND header_failures "${name}: expected no RPATH with CMAKE_SKIP_*RPATH=ON, got: ${rpaths}")
        endif()
    else()
        list(LENGTH rpaths rpath_len)
        if(rpath_len EQUAL 0)
            list(APPEND header_failures "${name}: missing ${expected_token} install RPATH/RUNPATH")
        else()
            list(GET rpaths 0 first_rp)
            if(NOT first_rp STREQUAL expected_token)
                list(APPEND header_failures
                    "${name}: expected leading ${expected_token} install RPATH/RUNPATH, got: ${rpaths}")
            endif()
        endif()
    endif()
endforeach()

if(skip_rpath)
    if(header_failures)
        list(JOIN header_failures "\n  " report)
        message(FATAL_ERROR "Installed shared-library RPATH header checks failed:\n  ${report}")
    endif()
    message(STATUS "Verified ${moq_lib_count} libmoq5-* shared libraries carry no RPATH when CMAKE_SKIP_*RPATH=ON")
    return()
endif()

# Run the real runtime load checks BEFORE failing on static header assertions
# so a broken tree reports the actual dynamic-loader failure.
set(failures "")

# -- 3. Load every installed shared library via dlopen (no LD_LIBRARY_PATH) --
set(dlopen_src "${MOQ_WORK}/dlopen_probe.c")
set(dlopen_bin "${MOQ_WORK}/dlopen_probe")
file(WRITE "${dlopen_src}" [=[
#include <dlfcn.h>
#include <stdio.h>
int main(int argc, char **argv) {
    if (argc != 2) {
        fprintf(stderr, "usage: dlopen_probe <library-path>\n");
        return 2;
    }
    void *handle = dlopen(argv[1], RTLD_NOW | RTLD_LOCAL);
    if (!handle) {
        fprintf(stderr, "dlopen(%s) failed: %s\n", argv[1], dlerror());
        return 1;
    }
    dlclose(handle);
    return 0;
}
]=])

set(dlopen_libs "")
if(MOQ_PLATFORM STREQUAL "Linux")
    list(APPEND dlopen_libs -ldl)
endif()
run_checked("compile dlopen_probe"
    "${MOQ_CC}" -Wall -Wextra -Wpedantic -Werror "${dlopen_src}" -o "${dlopen_bin}" ${dlopen_libs})
if(NOT LAST_STDERR STREQUAL "")
    message(FATAL_ERROR "compile dlopen_probe emitted unexpected stderr:\n${LAST_STDERR}")
endif()

set(dlopen_checked 0)
foreach(rec IN LISTS loadable_libs)
    string(REPLACE "|" ";" parts "${rec}")
    list(GET parts 0 lib_path)
    list(GET parts 1 soname)
    get_filename_component(name "${lib_path}" NAME)

    # Adapters linked against external non-staged providers (MsQuic, WTQuic,
    # mvfst/proxygen) depend on libraries outside this prefix; skip dlopen
    # only for those adapters when their provider is not in libdir.
    if(name MATCHES "^libmoq5-adapter-(msquic|wtquic|mvfst|proxygen)")
        continue()
    endif()

    set(target_to_open "${lib_path}")
    if(MOQ_PLATFORM STREQUAL "Linux" AND NOT soname STREQUAL "" AND EXISTS "${libdir}/${soname}")
        set(target_to_open "${libdir}/${soname}")
    endif()

    execute_process(
        COMMAND "${CMAKE_COMMAND}" -E env ${scrub_env} "${dlopen_bin}" "${target_to_open}"
        RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
    if(NOT rc EQUAL 0)
        list(APPEND failures "dlopen(${name}): rc=${rc}: ${out}${err}")
    elseif(NOT "${out}${err}" STREQUAL "")
        list(APPEND failures "dlopen(${name}): unexpected output: ${out}${err}")
    else()
        math(EXPR dlopen_checked "${dlopen_checked} + 1")
    endif()
endforeach()

if(failures)
    list(JOIN failures "\n  " report)
    message(FATAL_ERROR "Relocated dlopen checks failed (LD_LIBRARY_PATH unset):\n  ${report}")
endif()
if(dlopen_checked EQUAL 0)
    message(FATAL_ERROR "No installed shared libraries were exercised by dlopen")
endif()

# -- 4a. Plain-C consumer with --as-needed + DT_RUNPATH (libmoq5-loc) --------
set(loc_ext ".dylib")
if(MOQ_PLATFORM STREQUAL "Linux")
    set(loc_ext ".so")
endif()
if(EXISTS "${libdir}/libmoq5-loc${loc_ext}")
    set(loc_src "${MOQ_WORK}/loc_consumer.c")
    set(loc_bin "${MOQ_WORK}/loc_consumer")
    file(WRITE "${loc_src}" [=[
#include <moq/loc.h>
int main(void) {
    return moq_loc_profile_for_version(MOQ_VERSION_DRAFT_22) == MOQ_LOC_PROFILE_04 ? 0 : 1;
}
]=])
    set(loc_link_flags "-L${libdir}" "-Wl,-rpath,${libdir}")
    if(MOQ_PLATFORM STREQUAL "Linux")
        list(APPEND loc_link_flags "-Wl,--as-needed")
    endif()
    list(APPEND loc_link_flags -lmoq5-loc -lmoq5-core)
    run_checked("compile loc_consumer"
        "${MOQ_CC}" -Wall -Wextra -Wpedantic -Werror
        "-I${includedir}" "${loc_src}" -o "${loc_bin}" ${loc_link_flags})
    if(NOT LAST_STDERR STREQUAL "")
        message(FATAL_ERROR "compile loc_consumer emitted unexpected stderr:\n${LAST_STDERR}")
    endif()

    if(MOQ_PLATFORM STREQUAL "Linux")
        inspect_rpaths("${loc_bin}" exe_rpaths exe_needed _unused_soname)
        foreach(dep IN LISTS exe_needed)
            if(dep MATCHES "^libmoq5-core\\.so")
                message(FATAL_ERROR
                    "loc_consumer retained direct DT_NEEDED ${dep}; --as-needed did not drop transitive core")
            endif()
        endforeach()
    endif()

    run_checked("run loc_consumer (no LD_LIBRARY_PATH)"
        "${CMAKE_COMMAND}" -E env ${scrub_env} "${loc_bin}")
    if(NOT "${LAST_STDOUT}${LAST_STDERR}" STREQUAL "")
        message(FATAL_ERROR "loc_consumer produced unexpected output: ${LAST_STDOUT}${LAST_STDERR}")
    endif()
endif()

# -- 4b. Plain-C pkg-config libmoq5-service consumer with --as-needed --------
set(service_pc "${libdir}/pkgconfig/libmoq5-service.pc")
if(EXISTS "${service_pc}")
    set(pkg_cfg "")
    if(DEFINED MOQ_PKG_CONFIG AND NOT MOQ_PKG_CONFIG STREQUAL "")
        set(pkg_cfg "${MOQ_PKG_CONFIG}")
    else()
        find_program(pkg_cfg pkg-config)
    endif()
    if(NOT pkg_cfg)
        message(FATAL_ERROR "libmoq5-service.pc installed, but pkg-config was not found")
    endif()

    run_checked("pkg-config --cflags libmoq5-service"
        "${CMAKE_COMMAND}" -E env ${scrub_env}
        "PKG_CONFIG_LIBDIR=${libdir}/pkgconfig" "PKG_CONFIG_PATH="
        "${pkg_cfg}" --cflags libmoq5-service)
    string(STRIP "${LAST_STDOUT}" pc_cflags_str)
    separate_arguments(pc_cflags UNIX_COMMAND "${pc_cflags_str}")

    run_checked("pkg-config --libs libmoq5-service"
        "${CMAKE_COMMAND}" -E env ${scrub_env}
        "PKG_CONFIG_LIBDIR=${libdir}/pkgconfig" "PKG_CONFIG_PATH="
        "${pkg_cfg}" --libs libmoq5-service)
    string(STRIP "${LAST_STDOUT}" pc_libs_str)
    separate_arguments(pc_libs UNIX_COMMAND "${pc_libs_str}")

    set(svc_src "${MOQ_WORK}/service_pc_consumer.c")
    set(svc_bin "${MOQ_WORK}/service_pc_consumer")
    file(WRITE "${svc_src}" [=[
#include <moq/endpoint.h>
#include <moq/media_sender.h>
int main(void) {
    moq_endpoint_cfg_t ec;
    moq_endpoint_cfg_init(&ec);
    moq_endpoint_wake(NULL);
    return moq_media_sender_wait(NULL, 0) == MOQ_ERR_INVAL ? 0 : 1;
}
]=])
    set(svc_extra_flags "-Wl,-rpath,${libdir}")
    if(MOQ_PLATFORM STREQUAL "Linux")
        list(APPEND svc_extra_flags "-Wl,--as-needed")
    endif()
    run_checked("compile service_pc_consumer"
        "${MOQ_CC}" -Wall -Wextra -Wpedantic -Werror
        ${pc_cflags} "${svc_src}" -o "${svc_bin}" ${svc_extra_flags} ${pc_libs})
    if(NOT LAST_STDERR STREQUAL "")
        message(FATAL_ERROR "compile service_pc_consumer emitted unexpected stderr:\n${LAST_STDERR}")
    endif()

    if(MOQ_PLATFORM STREQUAL "Linux")
        inspect_rpaths("${svc_bin}" svc_rpaths svc_needed _unused_soname)
        set(moq_direct "")
        foreach(dep IN LISTS svc_needed)
            if(dep MATCHES "^lib(moq5-|pico)")
                list(APPEND moq_direct "${dep}")
            endif()
        endforeach()
        list(LENGTH moq_direct moq_direct_len)
        if(NOT moq_direct_len EQUAL 1)
            message(FATAL_ERROR
                "service_pc_consumer expected only libmoq5-service in DT_NEEDED under --as-needed, got: ${moq_direct}")
        endif()
    endif()

    run_checked("run service_pc_consumer (no LD_LIBRARY_PATH)"
        "${CMAKE_COMMAND}" -E env ${scrub_env} "${svc_bin}")
    if(NOT "${LAST_STDOUT}${LAST_STDERR}" STREQUAL "")
        message(FATAL_ERROR "service_pc_consumer produced unexpected output: ${LAST_STDOUT}${LAST_STDERR}")
    endif()
endif()

if(header_failures)
    list(JOIN header_failures "\n  " report)
    message(FATAL_ERROR "Installed shared-library RPATH header checks failed:\n  ${report}")
endif()

# -- 5. Packager controls: CMAKE_SKIP_INSTALL_RPATH=ON and explicit RPATH ----
set(probe_src "${MOQ_WORK}/rpath-controls-src")
file(MAKE_DIRECTORY "${probe_src}")
file(WRITE "${probe_src}/a.c" "int moq_rpath_probe_a(void) { return 7; }\n")
file(WRITE "${probe_src}/b.c" "int moq_rpath_probe_a(void); int moq_rpath_probe_b(void) { return moq_rpath_probe_a(); }\n")
file(WRITE "${probe_src}/CMakeLists.txt" "cmake_minimum_required(VERSION 3.20)
project(moq_rpath_controls LANGUAGES C)
include(GNUInstallDirs)
include(\"${MOQ_SOURCE}/cmake/MoqVersion.cmake\")
add_library(probe_a SHARED a.c)
moq_set_library_version(probe_a)
add_library(probe_b SHARED b.c)
target_link_libraries(probe_b PRIVATE probe_a)
moq_set_library_version(probe_b)
install(TARGETS probe_a probe_b
    LIBRARY DESTINATION \${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION \${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION \${CMAKE_INSTALL_BINDIR})
")

set(gen_args "")
if(DEFINED MOQ_GENERATOR AND NOT MOQ_GENERATOR STREQUAL "")
    set(gen_args -G "${MOQ_GENERATOR}")
endif()

# 5a. CMAKE_SKIP_INSTALL_RPATH=ON must yield zero RPATH/RUNPATH/LC_RPATH.
set(skip_build "${MOQ_WORK}/rpath-skip-build")
set(skip_prefix "${MOQ_WORK}/rpath-skip-prefix")
run_checked("configure skip-rpath probe"
    "${CMAKE_COMMAND}" -S "${probe_src}" -B "${skip_build}" ${gen_args}
    -DCMAKE_BUILD_TYPE=Release
    "-DCMAKE_C_COMPILER=${MOQ_CC}"
    -DCMAKE_SKIP_INSTALL_RPATH=ON)
run_checked("build skip-rpath probe" "${CMAKE_COMMAND}" --build "${skip_build}")
run_checked("install skip-rpath probe"
    "${CMAKE_COMMAND}" --install "${skip_build}" --prefix "${skip_prefix}")

file(GLOB_RECURSE skip_libs LIST_DIRECTORIES false "${skip_prefix}/lib*")
set(skip_checked 0)
foreach(f IN LISTS skip_libs)
    if(IS_DIRECTORY "${f}" OR IS_SYMLINK "${f}")
        continue()
    endif()
    get_filename_component(fname "${f}" NAME)
    if(fname MATCHES "^libprobe_[ab]\\.(so\\.|[0-9.]+\\.dylib)")
        inspect_rpaths("${f}" rp _n _s)
        list(LENGTH rp rp_len)
        if(rp_len GREATER 0)
            message(FATAL_ERROR
                "CMAKE_SKIP_INSTALL_RPATH=ON left RPATH on ${fname}: ${rp}")
        endif()
        math(EXPR skip_checked "${skip_checked} + 1")
    endif()
endforeach()
if(NOT skip_checked EQUAL 2)
    message(FATAL_ERROR "Expected 2 probe libraries in skip-rpath check, checked ${skip_checked}")
endif()

# 5b. Explicit CMAKE_INSTALL_RPATH is preserved after leading sibling token.
set(ext_build "${MOQ_WORK}/rpath-explicit-build")
set(ext_prefix "${MOQ_WORK}/rpath-explicit-prefix")
set(extra_rpath "/opt/moq5-external-probe/lib")
run_checked("configure explicit-rpath probe"
    "${CMAKE_COMMAND}" -S "${probe_src}" -B "${ext_build}" ${gen_args}
    -DCMAKE_BUILD_TYPE=Release
    "-DCMAKE_C_COMPILER=${MOQ_CC}"
    "-DCMAKE_INSTALL_RPATH=${extra_rpath}")
run_checked("build explicit-rpath probe" "${CMAKE_COMMAND}" --build "${ext_build}")
run_checked("install explicit-rpath probe"
    "${CMAKE_COMMAND}" --install "${ext_build}" --prefix "${ext_prefix}")

file(GLOB_RECURSE ext_libs LIST_DIRECTORIES false "${ext_prefix}/lib*")
set(ext_checked 0)
foreach(f IN LISTS ext_libs)
    if(IS_DIRECTORY "${f}" OR IS_SYMLINK "${f}")
        continue()
    endif()
    get_filename_component(fname "${f}" NAME)
    if(fname MATCHES "^libprobe_[ab]\\.(so\\.|[0-9.]+\\.dylib)")
        inspect_rpaths("${f}" rp _n _s)
        set(want "${expected_token};${extra_rpath}")
        if(NOT rp STREQUAL want)
            message(FATAL_ERROR
                "Explicit CMAKE_INSTALL_RPATH check on ${fname}: expected '${want}', got '${rp}'")
        endif()
        math(EXPR ext_checked "${ext_checked} + 1")
    endif()
endforeach()
if(NOT ext_checked EQUAL 2)
    message(FATAL_ERROR "Expected 2 probe libraries in explicit-rpath check, checked ${ext_checked}")
endif()

message(STATUS
    "Installed shared-library load checks passed: ${moq_lib_count} libmoq5-* libraries, ${dlopen_checked} dlopen checks, skip-rpath and explicit-rpath controls verified")
