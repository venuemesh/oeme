# SPDX-License-Identifier: Apache-2.0
# Not part of the main build: there it would find the core by its targets and prove nothing.
cmake_minimum_required(VERSION 3.28)
project(oeme_consumer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(oeme 0.1 REQUIRED)

add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE oeme::core oeme::client oeme::gateway)
