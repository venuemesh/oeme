# SPDX-License-Identifier: Apache-2.0

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

set(OEME_INSTALL_CMAKEDIR "${CMAKE_INSTALL_LIBDIR}/cmake/oeme")

set(_exchange_installed)
foreach(module IN LISTS oeme_core_modules)
    set_target_properties(oeme_${module} PROPERTIES EXPORT_NAME ${module})
    list(APPEND _exchange_installed oeme_${module})
endforeach()
set_target_properties(oeme_core PROPERTIES EXPORT_NAME core)

set_target_properties(oeme_wire PROPERTIES EXPORT_NAME wire)
set_target_properties(oeme_gateway PROPERTIES EXPORT_NAME gateway)
set_target_properties(oeme_client PROPERTIES EXPORT_NAME client)
list(APPEND _exchange_installed oeme_wire oeme_gateway oeme_client)

# A static library's private links are still its consumers' to link, so the export carries them.
set_target_properties(oeme_project_warnings PROPERTIES EXPORT_NAME project_warnings)
set_target_properties(oeme_core_options PROPERTIES EXPORT_NAME core_options)
set_target_properties(oeme_sanitizers PROPERTIES EXPORT_NAME sanitizers)
set_target_properties(oeme_wrapv PROPERTIES EXPORT_NAME wrapv)

install(TARGETS oeme_core ${_exchange_installed}
                oeme_project_warnings oeme_core_options oeme_sanitizers oeme_wrapv
        EXPORT oeme-targets
        ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}"
        FILE_SET HEADERS DESTINATION "${CMAKE_INSTALL_INCLUDEDIR}")

# Own folder: a system's liblz4.a must not be overwritten by, or mistaken for, this one.
set_target_properties(lz4_static PROPERTIES EXPORT_NAME lz4)
install(TARGETS lz4_static
        EXPORT oeme-targets
        ARCHIVE DESTINATION "${CMAKE_INSTALL_LIBDIR}/oeme")

install(EXPORT oeme-targets
        NAMESPACE oeme::
        DESTINATION "${OEME_INSTALL_CMAKEDIR}")

configure_package_config_file(
    "${CMAKE_CURRENT_LIST_DIR}/oeme-config.cmake.in"
    "${CMAKE_CURRENT_BINARY_DIR}/oeme-config.cmake"
    INSTALL_DESTINATION "${OEME_INSTALL_CMAKEDIR}")
# 0.x: a minor version may change anything.
write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/oeme-config-version.cmake"
    VERSION "${PROJECT_VERSION}"
    COMPATIBILITY SameMinorVersion)
install(FILES
            "${CMAKE_CURRENT_BINARY_DIR}/oeme-config.cmake"
            "${CMAKE_CURRENT_BINARY_DIR}/oeme-config-version.cmake"
        DESTINATION "${OEME_INSTALL_CMAKEDIR}")

# LZ4's BSD-2-Clause licence must travel with every copy of liblz4.a; toml++ is compiled in.
install(FILES
            "${PROJECT_SOURCE_DIR}/LICENSE"
            "${PROJECT_SOURCE_DIR}/NOTICE"
            "${PROJECT_SOURCE_DIR}/THIRD-PARTY-NOTICES"
        DESTINATION "${CMAKE_INSTALL_DATADIR}/doc/oeme")
