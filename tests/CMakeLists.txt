add_executable(flux_test_core test_core.cpp)
target_link_libraries(flux_test_core PRIVATE flux)
target_compile_options(flux_test_core PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME flux_test_core COMMAND flux_test_core)

add_executable(flux_test_sinks test_sinks.cpp)
target_link_libraries(flux_test_sinks PRIVATE flux)
target_compile_options(flux_test_sinks PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME flux_test_sinks COMMAND flux_test_sinks)

add_executable(flux_test_concurrency test_concurrency.cpp)
target_link_libraries(flux_test_concurrency PRIVATE flux)
target_compile_options(flux_test_concurrency PRIVATE -Wall -Wextra -Wpedantic)
add_test(NAME flux_test_concurrency COMMAND flux_test_concurrency)
