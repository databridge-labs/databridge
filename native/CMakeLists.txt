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

option(DATABRIDGE_ARROW "Build Arrow interoperability probe" OFF)
if(DATABRIDGE_ARROW)
    find_package(Python3 REQUIRED COMPONENTS Interpreter Development.Module)
    execute_process(
        COMMAND "${Python3_EXECUTABLE}" -c "import pyarrow; print(pyarrow.get_include())"
        OUTPUT_VARIABLE ARROW_INCLUDE OUTPUT_STRIP_TRAILING_WHITESPACE
        COMMAND_ERROR_IS_FATAL ANY)
    Python3_add_library(_databridge_arrow MODULE WITH_SOABI src/arrow_bridge.cpp)
    target_compile_features(_databridge_arrow PRIVATE cxx_std_20)
    target_include_directories(_databridge_arrow PRIVATE "${ARROW_INCLUDE}")
    if(BUILD_TESTING)
        add_test(NAME arrow_interop
            COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/tests/arrow_interop.py"
                    "$<TARGET_FILE_DIR:_databridge_arrow>")
    endif()
endif()
