# One shared library's exports against its committed symbol lists.
#
#   cmake -DLIBRARY=<file> -DLISTS=<list>[|<list>...] -DMODE=exact|subset
#         -DFORMAT=ELF|MACHO [-DNM=<nm>] [-DREADELF=<readelf>]
#         -P CheckLibraryExports.cmake
#
# The expected set is the union of the lists: one symbol name per line, no
# duplicates. exact: the library exports that set and nothing else (the
# release configuration of record). subset: every export is in the set, and
# the set may hold names this configuration does not build.
#
# An export is a defined symbol a consumer can bind to: on ELF a dynamic
# symbol that is GLOBAL, WEAK or UNIQUE with DEFAULT or PROTECTED
# visibility, apart from _init and _fini, the entry points the ELF dynamic
# section names; on Mach-O an external symbol (a private external is not
# one), without the leading underscore.
cmake_minimum_required(VERSION 3.20)

foreach(var LIBRARY LISTS MODE FORMAT)
    if(NOT DEFINED ${var} OR "${${var}}" STREQUAL "")
        message(FATAL_ERROR "${var} is required")
    endif()
endforeach()
if(NOT MODE MATCHES "^(exact|subset)$" OR NOT FORMAT MATCHES "^(ELF|MACHO)$")
    message(FATAL_ERROR "MODE must be exact or subset, FORMAT ELF or MACHO")
endif()
if(NOT EXISTS "${LIBRARY}")
    message(FATAL_ERROR "library not found: ${LIBRARY}")
endif()

set(expected)
string(REPLACE "|" ";" lists "${LISTS}")
foreach(list_file IN LISTS lists)
    if(NOT EXISTS "${list_file}")
        message(FATAL_ERROR "symbol list not found: ${list_file}")
    endif()
    file(STRINGS "${list_file}" names)
    if(NOT names)
        message(FATAL_ERROR "empty symbol list: ${list_file}")
    endif()
    foreach(name IN LISTS names)
        if(NOT name MATCHES "^[A-Za-z_][A-Za-z0-9_]*$" OR name IN_LIST expected)
            message(FATAL_ERROR "${list_file}: invalid or duplicate symbol: ${name}")
        endif()
        list(APPEND expected "${name}")
    endforeach()
endforeach()

if(FORMAT STREQUAL "MACHO")
    if(NOT NM)
        find_program(NM NAMES nm REQUIRED)
    endif()
    execute_process(COMMAND "${NM}" -m -gU "${LIBRARY}"
        RESULT_VARIABLE rc OUTPUT_VARIABLE symbols ERROR_VARIABLE err)
else()
    if(NOT READELF)
        find_program(READELF NAMES readelf REQUIRED)
    endif()
    execute_process(COMMAND "${READELF}" --wide --dyn-syms "${LIBRARY}"
        RESULT_VARIABLE rc OUTPUT_VARIABLE symbols ERROR_VARIABLE err)
endif()
if(NOT rc EQUAL 0)
    message(FATAL_ERROR "symbol inspection failed: ${rc}: ${err}")
endif()

set(actual)
string(REPLACE "\n" ";" lines "${symbols}")
foreach(line IN LISTS lines)
    string(STRIP "${line}" line)
    if(line STREQUAL "")
        continue()
    endif()
    set(name "")
    if(FORMAT STREQUAL "MACHO")
        if(line MATCHES "private external" OR NOT line MATCHES " external ([^ \t]+)$")
            continue()
        endif()
        set(name "${CMAKE_MATCH_1}")
        string(REGEX REPLACE "^_" "" name "${name}")
    else()
        if(NOT line MATCHES "^[0-9]+:[ \t]+[0-9a-fA-F]+[ \t]+[0-9a-fx]+[ \t]+[^ \t]+[ \t]+([^ \t]+)[ \t]+([^ \t]+)[ \t]+([^ \t]+)([ \t]+(.*))?$")
            continue()
        endif()
        # Copied out first: every MATCHES below resets CMAKE_MATCH_<n>.
        set(bind "${CMAKE_MATCH_1}")
        set(vis "${CMAKE_MATCH_2}")
        set(ndx "${CMAKE_MATCH_3}")
        set(sym "${CMAKE_MATCH_5}")
        if(ndx STREQUAL "UND" OR NOT bind MATCHES "^(GLOBAL|WEAK|UNIQUE)$"
                OR NOT vis MATCHES "^(DEFAULT|PROTECTED)$")
            continue()
        endif()
        # A versioned name (sym@VER) is the symbol itself.
        string(REGEX REPLACE "@.*$" "" name "${sym}")
        if(name MATCHES "^_(init|fini)$")
            continue()
        endif()
    endif()
    if(NOT name STREQUAL "")
        list(APPEND actual "${name}")
    endif()
endforeach()
list(REMOVE_DUPLICATES actual)
list(SORT actual)
list(SORT expected)
if(NOT actual)
    message(FATAL_ERROR "no export found in ${LIBRARY}; the inspection matched nothing")
endif()

set(unlisted)
foreach(name IN LISTS actual)
    if(NOT name IN_LIST expected)
        list(APPEND unlisted "${name}")
    endif()
endforeach()
set(missing)
if(MODE STREQUAL "exact")
    foreach(name IN LISTS expected)
        if(NOT name IN_LIST actual)
            list(APPEND missing "${name}")
        endif()
    endforeach()
endif()
get_filename_component(library_name "${LIBRARY}" NAME)
if(unlisted OR missing)
    list(JOIN unlisted "\n  " unlisted_text)
    list(JOIN missing "\n  " missing_text)
    message(FATAL_ERROR "${library_name}: exports differ from ${LISTS} (${MODE})\n"
        "exported but not listed:\n  ${unlisted_text}\n"
        "listed but not exported:\n  ${missing_text}")
endif()
list(LENGTH actual count)
list(LENGTH expected listed)
message(STATUS "${library_name}: ${count} exports, ${MODE} against ${listed} listed")
