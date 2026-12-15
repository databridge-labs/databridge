cmake_minimum_required(VERSION 3.20)
project(databridge_native VERSION 0.1.0 LANGUAGES CXX)

add_library(databridge_native STATIC src/engine.cpp)
target_compile_features(databridge_native PUBLIC cxx_std_20)
set_target_properties(databridge_native PROPERTIES CXX_EXTENSIONS OFF POSITION_INDEPENDENT_CODE ON)
target_include_directories(databridge_native PUBLIC include)

include(CTest)
if(BUILD_TESTING)
    add_executable(databridge_native_smoke tests/smoke.cpp)
    target_link_libraries(databridge_native_smoke PRIVATE databridge_native)
    add_test(NAME native_smoke COMMAND databridge_native_smoke)
endif()
