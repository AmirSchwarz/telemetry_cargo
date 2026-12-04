cmake_minimum_required(VERSION 3.18)
project(telemetry_jni LANGUAGES C)

set(TELEMETRY_FFI_LIBRARY "" CACHE FILEPATH "Built telemetry-ffi shared library for this target")
if(NOT EXISTS "${TELEMETRY_FFI_LIBRARY}")
    message(FATAL_ERROR "Set TELEMETRY_FFI_LIBRARY to the shared library for this target")
endif()

add_library(telemetry_ffi SHARED IMPORTED)
set_target_properties(telemetry_ffi PROPERTIES
    IMPORTED_LOCATION "${TELEMETRY_FFI_LIBRARY}"
    IMPORTED_NO_SONAME TRUE
)
add_library(telemetry_jni SHARED src/main/c/telemetry_jni.c)
if(APPLE)
    set(loader_directory "@loader_path")
else()
    set(loader_directory "$ORIGIN")
endif()
set_target_properties(telemetry_jni PROPERTIES
    BUILD_WITH_INSTALL_RPATH TRUE
    INSTALL_RPATH "${loader_directory}"
)
target_compile_features(telemetry_jni PRIVATE c_std_11)
target_include_directories(telemetry_jni PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/../../include")
if(NOT ANDROID)
    find_package(JNI REQUIRED COMPONENTS JVM)
    target_include_directories(telemetry_jni PRIVATE ${JNI_INCLUDE_DIRS})
endif()
target_link_libraries(telemetry_jni PRIVATE telemetry_ffi)
