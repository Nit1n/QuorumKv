cmake_minimum_required(VERSION 3.20)

project(QuorumKV
    VERSION 1.0.0
    LANGUAGES CXX
)

include(CTest)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Protobuf CONFIG REQUIRED)

add_library(quorumkv_logging
    src/logging.cpp
)

target_include_directories(quorumkv_logging
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_options(quorumkv_logging
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
)

add_library(quorumkv_internal_rpc
    proto/quorumkv/internal_rpc.proto
)

protobuf_generate(
    TARGET quorumkv_internal_rpc
    LANGUAGE cpp
    APPEND_PATH
)

target_include_directories(quorumkv_internal_rpc
    PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
)

target_link_libraries(quorumkv_internal_rpc
    PUBLIC
        protobuf::libprotobuf
)

target_compile_options(quorumkv_internal_rpc
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
)

add_executable(quorumkv
    src/client_connection.cpp
    src/main.cpp
    src/node_config.cpp
    src/node_connection.cpp
    src/operations.cpp
    src/protocol.cpp
    src/request_handler.cpp
    src/server.cpp
    src/storage.cpp
    src/wal.cpp
)

target_include_directories(quorumkv
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(quorumkv
    PRIVATE
        quorumkv_logging
        quorumkv_internal_rpc
)

target_compile_options(quorumkv
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
)

add_executable(quorumkv_health_monitor
    src/health_monitor.cpp
    src/health_monitor_main.cpp
    src/node_config.cpp
)

target_include_directories(quorumkv_health_monitor
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_compile_options(quorumkv_health_monitor
    PRIVATE
        -Wall
        -Wextra
        -Wpedantic
)

target_link_libraries(quorumkv_health_monitor
    PRIVATE
        quorumkv_logging
)

if(BUILD_TESTING)
    add_executable(logging_test
        tests/logging_test.cpp
    )

    target_link_libraries(logging_test PRIVATE quorumkv_logging)

    target_compile_options(logging_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    add_test(NAME logging_test COMMAND logging_test)

    add_executable(client_connection_test
        tests/client_connection_test.cpp
        src/client_connection.cpp
        src/operations.cpp
        src/protocol.cpp
        src/request_handler.cpp
        src/storage.cpp
        src/wal.cpp
    )

    target_include_directories(client_connection_test
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/include
    )

    target_link_libraries(client_connection_test
        PRIVATE
            quorumkv_logging
            quorumkv_internal_rpc
    )

    target_compile_options(client_connection_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    add_test(NAME client_connection_test COMMAND client_connection_test)

    add_executable(health_monitor_test
        tests/health_monitor_test.cpp
        src/health_monitor.cpp
    )

    target_include_directories(health_monitor_test
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/include
    )

    target_compile_options(health_monitor_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    target_link_libraries(health_monitor_test PRIVATE quorumkv_logging)

    add_test(NAME health_monitor_test COMMAND health_monitor_test)

    add_executable(node_connection_test
        tests/node_connection_test.cpp
        src/node_connection.cpp
    )

    target_include_directories(node_connection_test
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/include
    )

    target_link_libraries(node_connection_test
        PRIVATE
            quorumkv_logging
            quorumkv_internal_rpc
    )

    target_compile_options(node_connection_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    add_test(NAME node_connection_test COMMAND node_connection_test)

    add_executable(rpc_transport_test
        tests/rpc_transport_test.cpp
        src/client_connection.cpp
        src/node_connection.cpp
        src/operations.cpp
        src/protocol.cpp
        src/request_handler.cpp
        src/storage.cpp
        src/wal.cpp
    )

    target_include_directories(rpc_transport_test
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/include
    )

    target_link_libraries(rpc_transport_test
        PRIVATE
            quorumkv_logging
            quorumkv_internal_rpc
    )

    target_compile_options(rpc_transport_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    add_test(NAME rpc_transport_test COMMAND rpc_transport_test)

    add_executable(internal_rpc_test
        tests/internal_rpc_test.cpp
    )

    target_link_libraries(internal_rpc_test PRIVATE quorumkv_logging quorumkv_internal_rpc)

    target_compile_options(internal_rpc_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    add_test(NAME internal_rpc_test COMMAND internal_rpc_test)

    add_executable(storage_test
        tests/storage_test.cpp
        src/storage.cpp
        src/wal.cpp
    )

    target_include_directories(storage_test
        PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/include
    )

    target_compile_options(storage_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    target_link_libraries(storage_test PRIVATE quorumkv_logging)

    add_test(NAME storage_test COMMAND storage_test)

    add_executable(startup_failure_test
        tests/startup_failure_test.cpp
    )

    target_compile_options(startup_failure_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    target_link_libraries(startup_failure_test PRIVATE quorumkv_logging)

    add_test(NAME startup_failure_test
        COMMAND startup_failure_test $<TARGET_FILE:quorumkv>
    )

    add_executable(server_shutdown_test
        tests/server_shutdown_test.cpp
    )

    target_compile_options(server_shutdown_test
        PRIVATE
            -Wall
            -Wextra
            -Wpedantic
    )

    target_link_libraries(server_shutdown_test PRIVATE quorumkv_logging)

    add_test(NAME server_shutdown_test
        COMMAND server_shutdown_test $<TARGET_FILE:quorumkv>
    )
endif()