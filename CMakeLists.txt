cmake_minimum_required(VERSION 3.20)
project(linkgar VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(Arrow REQUIRED)
find_package(Parquet REQUIRED)
find_package(ArrowCompute REQUIRED)

add_library(linkgar STATIC
  src/yaml.cc
  src/types.cc
  src/metadata.cc
  src/arrow_util.cc
  src/writer.cc
  src/reader.cc
)
target_include_directories(linkgar PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(linkgar PUBLIC
  Arrow::arrow_shared
  Parquet::parquet_shared
  ArrowCompute::arrow_compute_shared
)
target_compile_options(linkgar PRIVATE -Wall -Wextra -Wno-unused-parameter)

enable_testing()
add_executable(test_linkgar tests/test_linkgar.cc)
target_link_libraries(test_linkgar PRIVATE linkgar)
target_compile_options(test_linkgar PRIVATE -Wall -Wextra)
add_test(NAME test_linkgar COMMAND test_linkgar ${CMAKE_BINARY_DIR}/test_data)

add_executable(hdmap_demo tools/hdmap_demo.cc)
target_link_libraries(hdmap_demo PRIVATE linkgar)
target_compile_options(hdmap_demo PRIVATE -Wall -Wextra)
