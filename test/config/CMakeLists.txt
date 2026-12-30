# SPDX-License-Identifier: Apache-2.0
oeme_add_test(config_test config_test.cpp)
target_link_libraries(config_test PRIVATE oeme::config)
target_compile_definitions(config_test
    PRIVATE OEME_EXAMPLE_CONFIG="${PROJECT_SOURCE_DIR}/deploy/config/oeme-node.toml"
            OEME_SETTINGS_TABLE="${PROJECT_SOURCE_DIR}/deploy/config/settings.md")

oeme_add_test(reference_test reference_test.cpp)
target_link_libraries(reference_test PRIVATE oeme::config)
target_compile_definitions(reference_test
    PRIVATE OEME_EXAMPLES="${PROJECT_SOURCE_DIR}/deploy/config/examples"
            OEME_REFERENCE_TABLE="${PROJECT_SOURCE_DIR}/deploy/config/reference.md")

oeme_add_test(profile_test profile_test.cpp)
target_link_libraries(profile_test PRIVATE oeme::config)
