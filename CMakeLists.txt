cmake_minimum_required(VERSION 3.15)
project(mapreduce)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Protobuf REQUIRED)
find_package(gRPC CONFIG REQUIRED)

set(GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)

set(PROTO_FILE ${CMAKE_CURRENT_SOURCE_DIR}/src/service.proto)

add_library(proto_files STATIC)

protobuf_generate(
    TARGET proto_files
    LANGUAGE cpp
    PROTOS ${PROTO_FILE}
    IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/src
)

protobuf_generate(
    TARGET proto_files
    LANGUAGE grpc
    GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
    PROTOS ${PROTO_FILE}
    PLUGIN protoc-gen-grpc=${GRPC_CPP_PLUGIN_EXECUTABLE}
    IMPORT_DIRS ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_include_directories(proto_files
    PUBLIC
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/src
)

target_link_libraries(proto_files
    PUBLIC
    gRPC::grpc++
    protobuf::libprotobuf
)


add_executable(server src/server.cpp)
target_link_libraries(server PRIVATE proto_files)

add_executable(client src/client.cpp)
target_link_libraries(client PRIVATE proto_files)