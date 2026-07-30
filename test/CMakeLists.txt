cmake_minimum_required(VERSION 3.7)

project(test-redis)

set(CMAKE_CXX_STANDARD 26)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "Choose the type of build." FORCE)
    set_property(CACHE CMAKE_BUILD_TYPE PROPERTY STRINGS "Debug" "Release" "MinSizeRel" "RelWithDebInfo")
endif()

set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -static-libstdc++ -static-libgcc")

message(STATUS "Downloading and extracting boost library sources. This will take some time...")
include(FetchContent)
set(FETCHCONTENT_QUIET OFF)
set(BOOST_INCLUDE_LIBRARIES asio)
FetchContent_Declare(
    Boost
    URL https://github.com/boostorg/boost/releases/download/boost-1.92.0.beta1/boost-1.92.0.beta1-cmake.tar.gz
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
    USES_TERMINAL_DOWNLOAD TRUE
    GIT_PROGRESS TRUE
    DOWNLOAD_NO_EXTRACT FALSE
)
FetchContent_MakeAvailable(Boost)

include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
)
# For Windows: Prevent overriding the parent project's compiler/linker settings
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

include(FetchContent)
FetchContent_Declare(
  fmt
  URL https://github.com/fmtlib/fmt/archive/refs/tags/10.2.1.tar.gz
)
FetchContent_MakeAvailable(fmt)

set(CMAKE_CXX_STANDARD_INCLUDE_DIRECTORIES ${CMAKE_CXX_IMPLICIT_INCLUDE_DIRECTORIES})
set(RUST_STATIC_LIB "${CMAKE_CURRENT_SOURCE_DIR}/../target/release/libredisx.a")

add_executable(test_redisx src/test_redisx.cpp src/test_redisx_asio.cpp)
target_link_libraries(test_redisx PRIVATE ${RUST_STATIC_LIB} dl pthread fmt::fmt-header-only GTest::gtest GTest::gtest_main Boost::asio)
target_include_directories(test_redisx PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include)
#target_compile_options(test_redisx PRIVATE -fsanitize=address -fno-omit-frame-pointer -g)
#target_link_options(test_redisx PRIVATE -fsanitize=address)

add_executable(test src/test.cpp)
target_link_libraries(test PRIVATE ${RUST_STATIC_LIB} dl pthread fmt::fmt-header-only GTest::gtest GTest::gtest_main Boost::asio)
target_include_directories(test PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/../include)
#target_compile_options(test PRIVATE -fsanitize=address -fno-omit-frame-pointer -g)
#target_link_options(test PRIVATE -fsanitize=address)