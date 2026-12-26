cmake_minimum_required(VERSION 3.22)
project(flux-log LANGUAGES CXX)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
option(FLUX_BUILD_TESTS "Build tests" OFF)
option(FLUX_BUILD_BENCH "Build benchmarks" OFF)
option(FLUX_BUILD_EXAMPLES "Build examples" ON)
add_library(flux STATIC
  src/backend.cpp
  src/formatter.cpp
  src/logger.cpp
  src/registry.cpp
  src/sinks/daily_sink.cpp
  src/sinks/file_sink.cpp
  src/sinks/stdout_sink.cpp
)
target_include_directories(flux
  PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_options(flux PRIVATE -Wall -Wextra -Wpedantic)
if(UNIX)
  target_link_libraries(flux PUBLIC pthread)
endif()
install(TARGETS flux ARCHIVE DESTINATION lib)
install(DIRECTORY include/ DESTINATION include)
if(FLUX_BUILD_BENCH)
  add_subdirectory(bench)
endif()
if(FLUX_BUILD_EXAMPLES)
  add_subdirectory(examples)
endif()
