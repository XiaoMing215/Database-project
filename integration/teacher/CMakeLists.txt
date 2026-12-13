cmake_minimum_required(VERSION 3.20)
project(teacher_integration LANGUAGES CXX)

if(NOT DEFINED TEACHER_ROOT OR TEACHER_ROOT STREQUAL "")
  message(FATAL_ERROR "TEACHER_ROOT must point to the pinned teacher checkout")
endif()

find_package(Threads REQUIRED)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

get_filename_component(PROJECT_ROOT "${CMAKE_CURRENT_LIST_DIR}/../.." ABSOLUTE)

# Keep this source list in lockstep with the root tsdb target.  It is rebuilt
# here so the namespace-renamed core never links the ordinary libtsdb.a.
set(TEACHER_CORE_SOURCES
  "${PROJECT_ROOT}/src/config.cpp"
  "${PROJECT_ROOT}/src/engine.cpp"
  "${PROJECT_ROOT}/src/phase02_internal.cpp"
  "${PROJECT_ROOT}/src/durable.cpp"
  "${PROJECT_ROOT}/src/segment.cpp"
  "${PROJECT_ROOT}/src/segment_index.cpp"
  "${PROJECT_ROOT}/src/manifest.cpp"
  "${PROJECT_ROOT}/src/query.cpp"
  "${PROJECT_ROOT}/src/compaction.cpp"
)

add_library(teacher_core STATIC ${TEACHER_CORE_SOURCES})
target_compile_features(teacher_core PRIVATE cxx_std_20)
target_compile_definitions(teacher_core PRIVATE tsdb=gp7_native)
target_link_libraries(teacher_core PRIVATE Threads::Threads)
target_include_directories(teacher_core PRIVATE
  "${PROJECT_ROOT}/include"
)
set_target_properties(teacher_core PROPERTIES OUTPUT_NAME teacher_core)

set(TEACHER_ADAPTER_SOURCES
  "${CMAKE_CURRENT_LIST_DIR}/lifecycle.cpp"
  "${CMAKE_CURRENT_LIST_DIR}/write.cpp"
  "${CMAKE_CURRENT_LIST_DIR}/scan.cpp"
  "${CMAKE_CURRENT_LIST_DIR}/aggregate.cpp"
)
set(TEACHER_ADAPTER_READY TRUE)
foreach(source IN LISTS TEACHER_ADAPTER_SOURCES)
  if(NOT EXISTS "${source}")
    set(TEACHER_ADAPTER_READY FALSE)
  endif()
endforeach()

if(TEACHER_ADAPTER_READY)
  add_library(teacher_adapter STATIC ${TEACHER_ADAPTER_SOURCES})
  target_compile_features(teacher_adapter PRIVATE cxx_std_20)
  target_include_directories(teacher_adapter BEFORE PRIVATE
    "${TEACHER_ROOT}/include"
    "${CMAKE_CURRENT_LIST_DIR}"
    "${PROJECT_ROOT}/include"
  )
  target_link_libraries(teacher_adapter PRIVATE teacher_core Threads::Threads)
  set_target_properties(teacher_adapter PROPERTIES OUTPUT_NAME teacher_adapter)
else()
  message(STATUS "B02 adapter sources are incomplete; configuring teacher_core only")
endif()

