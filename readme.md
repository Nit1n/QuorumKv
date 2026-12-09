# QuorumKV

## Overview

QuorumKV is a C++20 TCP key-value server with WAL-backed storage and peer RPC
scaffolding. Raft consensus and data replication are not implemented yet.

## Build

The project requires macOS, CMake 3.20 or newer, a C++20 compiler, and the
Protocol Buffers compiler and C++ library. Install Protocol Buffers with
Homebrew:

```sh
brew install protobuf
```

From the project root, configure and build:

```sh
cmake -S . -B build
cmake --build build
```

The server executable is `build/quorumkv`.
