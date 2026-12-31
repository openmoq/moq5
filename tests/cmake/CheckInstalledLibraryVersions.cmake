# Installs the parent shared build into a scratch prefix and checks the
# version every installed library carries. The libraries are found in the
# prefix, not listed by hand, so a library added later is checked too.
#
# Every installed library is a libmoq one, apart from the staged PicoQUIC
# libraries, which keep their upstream names and are not checked. Each
# libmoq shared library has:
#   - Linux: the file lib<name>.so.<VERSION>, the SONAME
#     lib<name>.so.<SOVERSION> as a link to it, and the link lib<name>.so;
#   - Apple: the file lib<name>.<VERSION>.dylib, the install name
#     @rpath/lib<name>.<SOVERSION>.dylib with compatibility version SOVERSION
#     and current version VERSION, and the links lib<name>.<SOVERSION>.dylib
#     and lib<name>.dylib.
#
# VERSION and SOVERSION are worked out here from core/include/moq/version.h,
# not taken from the build: MAJOR.MINOR.PATCH, and the compatibility line
# MAJOR.MINOR while MAJOR is 0, MAJOR from 1.0.
#
# The relay libraries (libmoq5-relay-core, libmoq5-relay) sit outside the
# line's promise: their API and layouts may change in any release, so their
# SOVERSION is VERSION itself. Their SONAME or install name is then the file,
# with compatibility version VERSION, the only link is lib<name>.so or
# lib<name>.dylib, and no installed file carries the line.
#
# Inputs: MOQ_BUILD (build tree), MOQ_PREFIX (scratch prefix, recreated),
# MOQ_LIBDIR (CMAKE_INSTALL_LIBDIR), optional MOQ_CONFIG (multi-config),
# MOQ_PLATFORM (Linux or Darwin), MOQ_VERSION_HEADER (version.h), optional
# READELF, optional
# MOQ_LISTED (|-separated library names, lib<name> without a suffix: every
# installed shared library must be one of them, so none ships without a
# committed symbol list), optional MOQ_EXPECTED (|-separated library names
# that must be among the installed shared libraries).
cmake_minimum_required(VERSION 3.20)

foreach(var MOQ_BUILD MOQ_PREFIX MOQ_LIBDIR MOQ_PLATFORM MOQ_VERSION_HEADER)
    if(NOT DEFINED ${var} OR "${${var}}" STREQUAL "")
        message(FATAL_ERROR "${var} is required")
    endif()
endforeach()
if(NOT MOQ_PLATFORM MATCHES "^(Linux|Darwin)$")
    message(FATAL_ERROR "MOQ_PLATFORM must be Linux or Darwin, not ${MOQ_PLATFORM}")
endif()
file(STRINGS "${MOQ_VERSION_HEADER}" version_lines
    REGEX "^#define MOQ_VERSION_(MAJOR|MINOR|PATCH) [0-9]+$")
foreach(part IN ITEMS MAJOR MINOR PATCH)
    set(v_${part} "")
    foreach(line IN LISTS version_lines)
        if(line MATCHES "^#define MOQ_VERSION_${part} ([0-9]+)$")
            set(v_${part} "${CMAKE_MATCH_1}")
        endif()
    endforeach()
    if(v_${part} STREQUAL "")
        message(FATAL_ERROR "${MOQ_VERSION_HEADER}: no MOQ_VERSION_${part}")
    endif()
endforeach()
set(MOQ_VERSION "${v_MAJOR}.${v_MINOR}.${v_PATCH}")
if(v_MAJOR EQUAL 0)
    set(MOQ_SOVERSION "${v_MAJOR}.${v_MINOR}")
else()
    set(MOQ_SOVERSION "${v_MAJOR}")
endif()

set(library_prefix "libmoq5-")
# The libraries whose SONAME or install name carries the release.
set(release_libraries libmoq5-relay-core libmoq5-relay)
# Upstream PicoQUIC libraries, and the picotls archives they link, staged
# beside ours under their own names.
set(staged_re "^lib(picoquic-core|picohttp-core|picoquic-log|picotls-(core|openssl|minicrypto|fusion))[.]")

file(REMOVE_RECURSE "${MOQ_PREFIX}")
set(config_args "")
if(DEFINED MOQ_CONFIG AND NOT MOQ_CONFIG STREQUAL "")
    set(config_args --config "${MOQ_CONFIG}")
endif()
execute_process(
    COMMAND "${CMAKE_COMMAND}" --install "${MOQ_BUILD}" --prefix "${MOQ_PREFIX}"
        ${config_args}
    RESULT_VARIABLE install_rc
    OUTPUT_VARIABLE install_out
    ERROR_VARIABLE install_out)
if(NOT install_rc EQUAL 0)
    message(FATAL_ERROR "install into ${MOQ_PREFIX} failed (${install_rc}):\n${install_out}")
endif()

# A dylib's compatibility and current versions are printed with three parts.
function(three_parts version out)
    string(REPLACE "." ";" parts "${version}")
    list(LENGTH parts n)
    while(n LESS 3)
        list(APPEND parts 0)
        math(EXPR n "${n} + 1")
    endwhile()
    list(JOIN parts "." joined)
    set(${out} "${joined}" PARENT_SCOPE)
endfunction()

if(MOQ_PLATFORM STREQUAL "Linux")
    if(NOT READELF)
        find_program(READELF NAMES readelf REQUIRED)
    endif()
    set(real_re "^(${library_prefix}[A-Za-z0-9_.-]+)\\.so\\.(.+)$")
    set(unversioned_re "^${library_prefix}.*\\.so$")
else()
    find_program(OTOOL NAMES otool REQUIRED)
    set(real_re "^(${library_prefix}[A-Za-z0-9_-]+)\\.([0-9][0-9.]*)\\.dylib$")
    set(unversioned_re "^${library_prefix}[A-Za-z0-9_-]+\\.dylib$")
endif()

set(libdir "${MOQ_PREFIX}/${MOQ_LIBDIR}")
file(GLOB entries LIST_DIRECTORIES false "${libdir}/lib*")
set(failures "")
set(checked "")
set(checked_bases "")
foreach(path IN LISTS entries)
    get_filename_component(name "${path}" NAME)
    if(name MATCHES "${staged_re}")
        continue()
    endif()
    if(NOT name MATCHES "^${library_prefix}")
        list(APPEND failures "${name}: an installed library outside the ${library_prefix}* names")
        continue()
    endif()
    if(IS_SYMLINK "${path}")
        continue()
    endif()
    if(name MATCHES "${unversioned_re}")
        list(APPEND failures "${name}: a shared library without a version in its file name")
        continue()
    endif()
    if(NOT name MATCHES "${real_re}")
        # Static archives and anything else that is not a shared library.
        continue()
    endif()
    set(base "${CMAKE_MATCH_1}")
    set(version "${CMAKE_MATCH_2}")
    if(NOT version STREQUAL MOQ_VERSION)
        list(APPEND failures "${name}: file version ${version}, expected ${MOQ_VERSION}")
    endif()
    if(base IN_LIST release_libraries)
        set(soversion "${MOQ_VERSION}")
    else()
        set(soversion "${MOQ_SOVERSION}")
    endif()
    if(MOQ_PLATFORM STREQUAL "Linux")
        set(soname_file "${base}.so.${soversion}")
        set(line_file "${base}.so.${MOQ_SOVERSION}")
        set(dev_file "${base}.so")
        execute_process(COMMAND "${READELF}" -d "${path}"
            RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
        if(NOT rc EQUAL 0 OR NOT out MATCHES "\\(SONAME\\)[^\n]*\\[([^]\n]+)\\]")
            list(APPEND failures "${name}: no SONAME (${rc}: ${err})")
            continue()
        endif()
        set(identity "${CMAKE_MATCH_1}")
        if(NOT identity STREQUAL soname_file)
            list(APPEND failures "${name}: SONAME ${identity}, expected ${soname_file}")
        endif()
    else()
        set(soname_file "${base}.${soversion}.dylib")
        set(line_file "${base}.${MOQ_SOVERSION}.dylib")
        set(dev_file "${base}.dylib")
        execute_process(COMMAND "${OTOOL}" -l "${path}"
            RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE err)
        if(NOT rc EQUAL 0 OR NOT out MATCHES
           "cmd LC_ID_DYLIB\n[^\n]*\n[ \t]*name ([^ \n]+)[^\n]*\n[^\n]*\n[ \t]*current version ([0-9.]+)\n[ \t]*compatibility version ([0-9.]+)")
            list(APPEND failures "${name}: no LC_ID_DYLIB (${rc}: ${err})")
            continue()
        endif()
        set(identity "${CMAKE_MATCH_1}")
        set(current "${CMAKE_MATCH_2}")
        set(compatibility "${CMAKE_MATCH_3}")
        three_parts("${MOQ_VERSION}" want_current)
        three_parts("${soversion}" want_compatibility)
        if(NOT identity STREQUAL "@rpath/${soname_file}")
            list(APPEND failures "${name}: install name ${identity}, expected @rpath/${soname_file}")
        endif()
        if(NOT current STREQUAL want_current)
            list(APPEND failures "${name}: current version ${current}, expected ${want_current}")
        endif()
        if(NOT compatibility STREQUAL want_compatibility)
            list(APPEND failures "${name}: compatibility version ${compatibility}, expected ${want_compatibility}")
        endif()
    endif()
    set(links "${dev_file}")
    if(soname_file STREQUAL name)
        # The release is the SONAME: no file may also carry the line.
        if(EXISTS "${libdir}/${line_file}" OR IS_SYMLINK "${libdir}/${line_file}")
            list(APPEND failures "${name}: ${line_file} is installed, but its SONAME carries the release")
        endif()
    else()
        list(APPEND links "${soname_file}")
    endif()
    foreach(link IN LISTS links)
        if(NOT IS_SYMLINK "${libdir}/${link}")
            list(APPEND failures "${name}: ${link} is not installed as a link")
            continue()
        endif()
        file(REAL_PATH "${libdir}/${link}" target)
        file(REAL_PATH "${path}" real)
        if(NOT target STREQUAL real)
            list(APPEND failures "${name}: ${link} resolves to ${target}, not ${real}")
        endif()
    endforeach()
    if(DEFINED MOQ_LISTED)
        string(REPLACE "|" ";" listed "${MOQ_LISTED}")
        if(NOT base IN_LIST listed)
            list(APPEND failures "${name}: no committed symbol list names ${base}")
        endif()
    endif()
    list(APPEND checked "${name} (${identity})")
    list(APPEND checked_bases "${base}")
endforeach()

if(DEFINED MOQ_EXPECTED AND NOT MOQ_EXPECTED STREQUAL "")
    string(REPLACE "|" ";" expected "${MOQ_EXPECTED}")
    foreach(base IN LISTS expected)
        if(NOT base IN_LIST checked_bases)
            list(APPEND failures "${base}: expected, but no such shared library is installed")
        endif()
    endforeach()
endif()

if(failures)
    list(JOIN failures "\n  " failure_text)
    message(FATAL_ERROR "installed library versions:\n  ${failure_text}")
endif()
list(LENGTH checked count)
if(count EQUAL 0)
    message(FATAL_ERROR "no ${library_prefix}* shared library under ${libdir}; the scan matched nothing")
endif()
list(JOIN checked "\n  " checked_text)
list(JOIN release_libraries " and " release_text)
message(STATUS "installed library versions: ${count} libraries carry ${MOQ_VERSION}; "
    "each SONAME carries the line ${MOQ_SOVERSION}, except ${release_text}'s, "
    "which carry the release:\n  ${checked_text}")
