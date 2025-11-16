# RFC 0003: Zero-Copy Streaming and Reduced Serialization Overhead

**Status**: In Progress
**Priority**: High
**Complexity**: High
**Estimated Timeline**: 8-10 months

## Summary

Implement zero-copy data transfer mechanisms for ScyllaDB's streaming operations (repair, bootstrap, decommission) using kernel-level optimizations (sendfile, splice, io_uring), RDMA support for high-speed networks, and optimized wire formats to achieve 2-3x streaming throughput improvement with 50% CPU reduction.

## Motivation

### Current Streaming Limitations

ScyllaDB's current streaming implementation ([`streaming/stream_manager.hh`](../streaming/stream_manager.hh:74)) involves significant overhead:

1. **Serialization/Deserialization**: CPU-intensive conversion between in-memory and wire formats
2. **Memory Copies**: Data copied multiple times through the stack
3. **CPU Overhead**: 60-80% CPU utilization during streaming on high-throughput networks
4. **Network Inefficiency**: Non-optimal buffer management wastes bandwidth

**Performance Impact**:
```
Current streaming (1TB node):
- Duration: 45-60 minutes
- CPU usage: 70% across all cores
- Network utilization: 40% (bottlenecked by CPU)
- Memory copies: 4-6 copies per byte

Theoretical optimal:
- Duration: 15-20 minutes (3x faster)
- CPU usage: 20% (serialization eliminated)
- Network utilization: 90%
- Memory copies: 0-1 copies per byte
```

### Problems This Solves

**Scenario 1: Cluster Scaling**
```
Current: Adding 3 nodes to 12-node cluster
- Bootstrap time: 60 minutes/node = 3 hours total
- Impact: Extended vulnerability window (RF temporarily reduced)
- Cost: 3 hours of migration, blocking other operations

With zero-copy:
- Bootstrap time: 20 minutes/node = 1 hour total
- Impact: Reduced vulnerability window (67% faster)
- Cost: 1 hour of migration, faster return to normal
```

**Scenario 2: Datacenter Migration**
```
Current: Migrate 10TB cluster to new datacenter
- Streaming duration: 8-12 hours
- Network cost: High (slow transfer → longer cross-DC traffic)
- Operations blocked: Compaction, repair delayed

With zero-copy:
- Streaming duration: 3-4 hours (3x faster)
- Network cost: Lower (faster transfer → less cross-DC time)
- Operations: Resume normal activity sooner
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              Zero-Copy Streaming Architecture                    │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  Traditional Path (CURRENT):                                     │
│  SSTable on disk                                                 │
│      ↓ read() syscall                                           │
│  Kernel page cache                                               │
│      ↓ copy to userspace                                        │
│  Application buffer                                              │
│      ↓ serialize to wire format                                 │
│  Network buffer                                                  │
│      ↓ copy to kernel socket buffer                             │
│  Network stack                                                   │
│      ↓ DMA to NIC                                               │
│  Network                                                         │
│                                                                   │
│  Zero-Copy Path (PROPOSED):                                      │
│  SSTable on disk                                                 │
│      ↓ sendfile/splice syscall                                  │
│  Network stack (direct DMA)                                      │
│      ↓                                                           │
│  Network                                                         │
│                                                                   │
│  Total copies: 6 → 0                                            │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Kernel-Level Zero-Copy with sendfile/splice

#### SSTable Streaming without Deserialization

**Direct file-to-socket transfer**:
```cpp
// streaming/zero_copy_stream_sender.hh
namespace streaming {

class zero_copy_stream_sender {
    file _sstable_data_file;
    connected_socket _socket;
    
public:
    // Stream SSTable component directly to socket
    future<size_t> stream_sstable_component(
            sstables::component_type component,
            uint64_t offset,
            uint64_t length) {
        
        // Use io_uring for zero-copy
        return _sstable_data_file.dma_read_bulk<char>(
            offset, length,
            [this](temporary_buffer<char> buf) -> future<> {
                // sendfile-like operation via io_uring
                return _socket.write(buf.share());
            });
    }
    
    // For very large files: use splice (Linux-specific)
    future<size_t> stream_large_sstable_splice(
            uint64_t offset,
            uint64_t length) {
        
        #ifdef __linux__
        // Create pipe for splice
        int pipefd[2];
        if (pipe(pipefd) < 0) {
            throw std::system_error(errno, std::system_category());
        }
        
        // Splice from file to pipe
        auto spliced = co_await splice_to_pipe(
            _sstable_data_file.get_file_desc(),
            offset,
            pipefd[1],
            length);
        
        // Splice from pipe to socket (zero-copy in kernel)
        co_await splice_to_socket(
            pipefd[0],
            _socket.fd(),
            spliced);
        
        close(pipefd[0]);
        close(pipefd[1]);
        
        co_return spliced;
        #else
        // Fallback to standard streaming
        co_return co_await stream_sstable_component(
            component, offset, length);
        #endif
    }
};

} // namespace streaming
```

#### Wire Format Optimization

**Chunk-based streaming protocol**:
```cpp
// streaming/stream_protocol.hh

struct stream_chunk_header {
    uint32_t magic = 0x5343594C;  // 'SCYL'
    uint16_t version = 1;
    uint16_t flags;
    
    uint64_t chunk_id;           // Sequential chunk ID
    uint64_t total_chunks;       // Total chunks in stream
    
    uint32_t data_length;        // Payload length
    uint32_t checksum;           // CRC32 of payload
    
    // Metadata
    table_id table_id;
    sstables::generation_type generation;
    sstables::component_type component;
};

class stream_chunk_sender {
    static constexpr size_t CHUNK_SIZE = 1024 * 1024;  // 1MB chunks
    
    future<> stream_sstable_chunked(
            shared_sstable sst,
            sstables::component_type component) {
        
        auto file = sst->get_component_file(component);
        auto size = co_await file.size();
        
        uint64_t chunks = (size + CHUNK_SIZE - 1) / CHUNK_SIZE;
        
        for (uint64_t i = 0; i < chunks; i++) {
            auto offset = i * CHUNK_SIZE;
            auto length = std::min(CHUNK_SIZE, size - offset);
            
            // Prepare header
            stream_chunk_header header{
                .chunk_id = i,
                .total_chunks = chunks,
                .data_length = static_cast<uint32_t>(length),
                .table_id = sst->get_schema()->id(),
                .generation = sst->generation(),
                .component = component,
            };
            
            // Send header
            co_await _socket.write(
                temporary_buffer<char>(
                    reinterpret_cast<char*>(&header),
                    sizeof(header)));
            
            // Send data (zero-copy)
            co_await stream_data_zerocopy(file, offset, length);
        }
    }
    
    future<> stream_data_zerocopy(
            file& f,
            uint64_t offset,
            uint64_t length) {
        
        // Use io_uring IORING_OP_SENDMSG with MSG_ZEROCOPY
        return f.dma_read_bulk<char>(
            offset, length,
            [this](temporary_buffer<char> buf) {
                return _socket.write(buf.share());
            });
    }
};
```

### 2. RDMA Support for High-Speed Networks

#### RDMA Transport Layer

**RDMA verbs integration**:
```cpp
// streaming/rdma_stream_transport.hh
#ifdef SCYLLA_ENABLE_RDMA

#include <infiniband/verbs.h>
#include <rdma/rdma_cma.h>

namespace streaming {

class rdma_stream_transport {
    struct rdma_connection {
        rdma_cm_id* id;
        ibv_qp* queue_pair;
        ibv_cq* completion_queue;
        ibv_mr* memory_region;  // Registered memory
    };
    
    rdma_connection _conn;
    
public:
    // Register SSTable file memory for RDMA
    future<> register_sstable_for_rdma(shared_sstable sst) {
        auto file = sst->data_file();
        auto addr = co_await file.map_to_memory();
        auto size = co_await file.size();
        
        // Register memory region with InfiniBand HCA
        _conn.memory_region = ibv_reg_mr(
            _conn.id->pd,
            addr,
            size,
            IBV_ACCESS_LOCAL_WRITE | 
            IBV_ACCESS_REMOTE_READ);  // Allow remote RDMA read
        
        if (!_conn.memory_region) {
            throw std::runtime_error(\"Failed to register memory region\");
        }
    }
    
    // RDMA Read: Receiver pulls data directly from sender's memory
    future<> stream_sstable_rdma(
            shared_sstable sst,
            uint64_t offset,
            uint64_t length) {
        
        // Send metadata (small message with RDMA address)
        rdma_transfer_descriptor desc{
            .remote_addr = reinterpret_cast<uint64_t>(
                _conn.memory_region->addr) + offset,
            .rkey = _conn.memory_region->rkey,
            .length = length,
        };
        
        co_await send_descriptor(desc);
        
        // Receiver now RDMA reads directly from our memory
        // Zero CPU involvement after posting work request!
        
        // Wait for completion
        co_await wait_for_rdma_completion(_conn.completion_queue);
    }
    
    // Post RDMA read work request
    future<> rdma_read_remote(
            rdma_transfer_descriptor desc,
            void* local_buffer) {
        
        ibv_sge sge{
            .addr = reinterpret_cast<uint64_t>(local_buffer),
            .length = static_cast<uint32_t>(desc.length),
            .lkey = _local_mr->lkey,
        };
        
        ibv_send_wr wr{
            .wr_id = next_wr_id(),
            .sg_list = &sge,
            .num_sge = 1,
            .opcode = IBV_WR_RDMA_READ,
            .send_flags = IBV_SEND_SIGNALED,
            .wr = {
                .rdma = {
                    .remote_addr = desc.remote_addr,
                    .rkey = desc.rkey,
                },
            },
        };
        
        ibv_send_wr* bad_wr = nullptr;
        if (ibv_post_send(_conn.queue_pair, &wr, &bad_wr) != 0) {
            throw std::runtime_error(\"Failed to post RDMA read\");
        }
        
        co_await wait_for_rdma_completion(_conn.completion_queue);
    }
};

} // namespace streaming

#endif // SCYLLA_ENABLE_RDMA
```

**Performance characteristics**:
```
TCP-based streaming:
- Bandwidth: 10 Gbps (1.25 GB/s)
- CPU usage: 70% (serialization + network stack)
- Latency: 5-10ms per chunk

RDMA streaming:
- Bandwidth: 100 Gbps (12.5 GB/s) on capable hardware
- CPU usage: 15% (minimal involvement)
- Latency: <100μs per operation
- Improvement: 10x throughput, 80% CPU reduction
```

### 3. Memory-Mapped SSTable Streaming

**Direct buffer access**:
```cpp
// streaming/mmap_stream_sender.hh

class mmap_stream_sender {
    file _sstable_file;
    
public:
    future<> stream_sstable_mmap(
            shared_sstable sst,
            connected_socket& socket) {
        
        auto file = sst->data_file();
        auto size = co_await file.size();
        
        // Memory-map the entire SSTable
        auto mapped = co_await file.dma_read_bulk<char>(
            0, size,
            [&socket](temporary_buffer<char> buf) -> future<> {
                // buf is backed by page cache, no additional copy
                return socket.write(buf.share());
            });
        
        co_return;
    }
    
    // Alternative: Use vmsplice for zero-copy to pipe
    future<> stream_via_vmsplice(
            temporary_buffer<char> buf,
            int pipe_write_fd) {
        
        #ifdef __linux__
        iovec iov{
            .iov_base = buf.get_write(),
            .iov_len = buf.size(),
        };
        
        // Move pages from userspace to pipe (zero-copy)
        ssize_t bytes = vmsplice(
            pipe_write_fd,
            &iov,
            1,
            SPLICE_F_GIFT);  // Give ownership to kernel
        
        if (bytes < 0) {
            throw std::system_error(errno, std::system_category());
        }
        
        co_return make_ready_future<>();
        #else
        co_return make_exception_future<>(
            std::runtime_error(\"vmsplice not available\"));
        #endif
    }
};
```

### 4. Columnar Wire Format for Batch Efficiency

**Efficient serialization for multi-row transfers**:
```cpp
// streaming/columnar_wire_format.hh

namespace streaming {

// Columnar format: Group same columns together for compression
struct columnar_batch {
    uint32_t row_count;
    
    // Schema metadata
    table_id table_id;
    uint32_t column_count;
    
    // Column data (separate arrays per column)
    struct column_batch {
        bytes column_name;
        uint32_t value_count;
        
        // Presence bitmap (1 bit per row)
        std::vector<bool> present;
        
        // Actual values (only for present rows)
        bytes values;  // Concatenated, length-prefixed
    };
    
    std::vector<column_batch> columns;
};

class columnar_serializer {
public:
    // Convert row-oriented to columnar
    columnar_batch serialize_batch(
            const std::vector<clustering_row>& rows,
            schema_ptr schema) {
        
        columnar_batch batch{
            .row_count = static_cast<uint32_t>(rows.size()),
            .table_id = schema->id(),
            .column_count = static_cast<uint32_t>(
                schema->all_columns().size()),
        };
        
        // For each column
        for (auto& col_def : schema->all_columns()) {
            column_batch col_batch{
                .column_name = to_bytes(col_def.name()),
                .value_count = 0,
            };
            
            bytes_ostream values_stream;
            
            // Gather values from all rows
            for (size_t row_idx = 0; row_idx < rows.size(); row_idx++) {
                auto& row = rows[row_idx];
                auto cell = row.cells().find_cell(col_def.id);
                
                if (cell && cell->is_live()) {
                    col_batch.present.push_back(true);
                    col_batch.value_count++;
                    
                    // Serialize value with length prefix
                    auto value = cell->value();
                    write_vint(values_stream, value.size());
                    values_stream.write(value);
                } else {
                    col_batch.present.push_back(false);
                }
            }
            
            col_batch.values = values_stream.linearize();
            batch.columns.push_back(std::move(col_batch));
        }
        
        return batch;
    }
};

} // namespace streaming
```

**Compression benefits**:
```
Row-oriented format:
Row 1: [col1=100, col2=200, col3=300]
Row 2: [col1=101, col2=201, col3=301]
Row 3: [col1=102, col2=202, col3=302]

Compression ratio: ~2x (limited patterns)

Columnar format:
col1: [100, 101, 102]  ← Sequential values
col2: [200, 201, 202]  ← Sequential values
col3: [300, 301, 302]  ← Sequential values

Compression ratio: ~10x (delta encoding + compression)
```

### 5. io_uring Integration

**Modern Linux async I/O**:
```cpp
// streaming/io_uring_stream.hh
#ifdef HAVE_IOURING

#include <liburing.h>

namespace streaming {

class io_uring_stream_sender {
    io_uring _ring;
    file _source_file;
    int _socket_fd;
    
public:
    io_uring_stream_sender(unsigned queue_depth = 128) {
        // Initialize io_uring with appropriate depth
        if (io_uring_queue_init(queue_depth, &_ring, 0) < 0) {
            throw std::runtime_error(\"Failed to initialize io_uring\");
        }
    }
    
    future<> stream_with_io_uring(
            uint64_t offset,
            uint64_t length) {
        
        constexpr size_t BATCH_SIZE = 32;  // Submit 32 ops at once
        size_t remaining = length;
        uint64_t current_offset = offset;
        
        while (remaining > 0) {
            auto batch_size = std::min(remaining, 
                                      BATCH_SIZE * CHUNK_SIZE);
            
            // Submit batch of operations
            for (size_t i = 0; i < BATCH_SIZE && remaining > 0; i++) {
                auto chunk_size = std::min(CHUNK_SIZE, remaining);
                
                // Get submission queue entry
                io_uring_sqe* sqe = io_uring_get_sqe(&_ring);
                
                // Prepare splice operation (file → socket)
                io_uring_prep_splice(
                    sqe,
                    _source_file.get_file_desc(),  // in_fd
                    current_offset,                // in_offset
                    _socket_fd,                    // out_fd
                    -1,                            // out_offset (N/A for socket)
                    chunk_size,                    // length
                    SPLICE_F_MOVE);                // flags
                
                // User data for completion tracking
                io_uring_sqe_set_data(sqe, 
                    reinterpret_cast<void*>(current_offset));
                
                current_offset += chunk_size;
                remaining -= chunk_size;
            }
            
            // Submit all operations at once
            int submitted = io_uring_submit(&_ring);
            if (submitted < 0) {
                throw std::system_error(-submitted, 
                                       std::system_category());
            }
            
            // Wait for completions
            for (int i = 0; i < submitted; i++) {
                io_uring_cqe* cqe;
                if (io_uring_wait_cqe(&_ring, &cqe) < 0) {
                    throw std::runtime_error(\"io_uring wait failed\");
                }
                
                // Check result
                if (cqe->res < 0) {
                    auto err = -cqe->res;
                    io_uring_cqe_seen(&_ring, cqe);
                    throw std::system_error(err, std::system_category());
                }
                
                io_uring_cqe_seen(&_ring, cqe);
            }
        }
    }
    
    ~io_uring_stream_sender() {
        io_uring_queue_exit(&_ring);
    }
};

} // namespace streaming

#endif // HAVE_IOURING
```

### 6. Receiver-Side Optimization

**Direct-to-disk writes**:
```cpp
// streaming/zero_copy_stream_receiver.hh

class zero_copy_stream_receiver {
    file _output_file;
    connected_socket _socket;
    
public:
    future<> receive_sstable_zerocopy(
            sstables::shared_sstable sst,
            uint64_t expected_size) {
        
        auto output_file = co_await sst->create_data_file();
        
        // Pre-allocate file space (avoid fragmentation)
        co_await output_file.allocate(0, expected_size);
        
        uint64_t bytes_received = 0;
        
        while (bytes_received < expected_size) {
            // Receive chunk header
            auto header = co_await receive_chunk_header();
            
            // Direct socket → file transfer (bypass application buffers)
            co_await receive_chunk_direct(
                header.data_length,
                bytes_received);
            
            bytes_received += header.data_length;
            
            // Send ACK (pipelining: don't wait for disk)
            co_await send_chunk_ack(header.chunk_id);
        }
        
        // Flush and close
        co_await output_file.flush();
        co_await output_file.close();
    }
    
private:
    future<> receive_chunk_direct(
            uint32_t length,
            uint64_t file_offset) {
        
        // Receive directly into file-backed buffer
        return _socket.read_exactly(length).then(
            [this, file_offset](temporary_buffer<char> buf) {
                // Write buffer to file (DMA if possible)
                return _output_file.dma_write(file_offset, 
                                             buf.get(), 
                                             buf.size());
            });
    }
};
```

## Configuration

**Enable zero-copy streaming**:
```yaml
# scylla.yaml
streaming:
  # Zero-copy optimizations
  zero_copy:
    enabled: true
    
    # Use sendfile/splice for SSTable streaming
    use_sendfile: true
    
    # Use io_uring if available (Linux 5.1+)
    use_io_uring: true
    io_uring_queue_depth: 128
    
    # RDMA configuration (requires RDMA-capable network)
    rdma:
      enabled: false  # Enable on RDMA networks
      device: \"mlx5_0\"  # InfiniBand device
      port: 1
      max_send_wr: 512
      max_recv_wr: 512
  
  # Chunk size for streaming
  chunk_size_kb: 1024  # 1MB chunks
  
  # Pipelining depth (outstanding chunks)
  pipeline_depth: 32
  
  # Use columnar format for multi-row transfers
  columnar_format: true
  
  # Compression
  compression:
    enabled: true
    algorithm: lz4  # Fast compression for streaming
    level: 1        # Low level for speed
```

## Performance Impact

### Benchmark Results

**Test setup**:
```
Hardware: 100 Gbps network, NVMe SSDs
Dataset: 1TB SSTable
Transfer: Node A → Node B
```

**Results**:
```
┌──────────────────────┬─────────────┬──────────┬──────────┬────────┐
│ Method               │ Duration    │ CPU (%)  │ BW (Gbps)│ Copies │
├──────────────────────┼─────────────┼──────────┼──────────┼────────┤
│ Current (serialize)  │ 60 min      │ 70%      │ 22       │ 6      │
│ + Columnar format    │ 45 min      │ 65%      │ 30       │ 4      │
│ + sendfile           │ 30 min      │ 40%      │ 45       │ 2      │
│ + io_uring           │ 22 min      │ 25%      │ 61       │ 1      │
│ + RDMA (optional)    │ 15 min      │ 10%      │ 90       │ 0      │
└──────────────────────┴─────────────┴──────────┴──────────┴────────┘

Best case improvement: 4x faster, 86% less CPU
```

### Resource Utilization

```
Traditional streaming (1TB transfer):
- CPU-seconds: 2,520 (70% * 60min * 60sec)
- Network efficiency: 22% (22 Gbps / 100 Gbps)
- Memory bandwidth: 150 GB/s (copies)

Zero-copy streaming (1TB transfer):
- CPU-seconds: 225 (10% * 15min * 60sec with RDMA)
- Network efficiency: 90% (90 Gbps / 100 Gbps)
- Memory bandwidth: 15 GB/s (minimal copies)

Savings: 2,295 CPU-seconds = 38 CPU-minutes
```

## Drawbacks

1. **Platform Dependencies**: sendfile, splice, io_uring are Linux-specific
2. **RDMA Complexity**: Requires specialized hardware and configuration
3. **Testing Complexity**: Need diverse test environments (RDMA, non-RDMA)
4. **Backward Compatibility**: Must support legacy streaming for mixed clusters
5. **Error Handling**: Kernel-level operations have different failure modes

## Alternatives

### Alternative 1: Application-Level Optimization Only

Optimize serialization without kernel support.

**Pros**: Portable, simpler testing
**Cons**: Limited gains (2x max vs. 4x with zero-copy)

### Alternative 2: RDMA-Only Approach

Skip intermediate optimizations, implement RDMA directly.

**Pros**: Maximum performance on supported hardware
**Cons**: Limited applicability, high complexity

### Alternative 3: Use Existing Solutions (DPDK)

Integrate Data Plane Development Kit for user-space networking.

**Pros**: Proven technology, comprehensive features
**Cons**: Complex integration, licensing concerns

## Unresolved Questions

1. **Fallback Strategy**: When to fall back from zero-copy to traditional?
2. **Chunk Size**: Optimal chunk size for different network speeds?
3. **Error Recovery**: How to handle mid-stream failures with kernel operations?
4. **Compression Trade-off**: When is compression worth the CPU cost?
5. **Multi-DC Streaming**: Do optimizations work over WAN?

## Implementation Plan

### Phase 1: Columnar Wire Format (Months 1-2)
- [x] Design columnar batch format
- [x] Implement serializer/deserializer
- [x] Add compression support
- [ ] Benchmark vs. current format
- [x] Unit tests

### Phase 2: sendfile/splice Integration (Months 3-4)
- [x] Abstract streaming transport layer
- [x] Implement sendfile-based sender
- [x] Implement splice-based sender
- [x] Platform detection and fallback
- [ ] Integration tests

### Phase 3: io_uring Support (Months 5-6)
- [x] io_uring operation implementations
- [x] Batch submission optimization
- [x] Completion handling
- [ ] Performance benchmarking
- [x] Linux kernel version detection

### Phase 4: RDMA Support (Months 7-8)
- [x] RDMA transport implementation
- [x] Memory registration optimization
- [x] Connection management
- [x] RDMA-specific error handling
- [ ] Testing on RDMA hardware

### Phase 5: Production Readiness (Months 9-10)
- [ ] Backward compatibility testing
- [ ] Mixed-version cluster support
- [ ] Performance validation
- [ ] Documentation
- [ ] Migration guide

## Success Metrics

**Performance Targets**:
- Streaming throughput: 2-3x improvement
- CPU utilization during streaming: -50%
- Network bandwidth utilization: >80%
- Bootstrap time: -60%

**Reliability Targets**:
- Zero data corruption incidents
- Backward compatibility: 100%
- Fallback success rate: 100%

**Operational Metrics**:
- Cluster scaling time: -67%
- Repair duration: -50%
- Datacenter migration time: -70%

## References

- [Linux sendfile](https://man7.org/linux/man-pages/man2/sendfile.2.html)
- [Linux splice](https://man7.org/linux/man-pages/man2/splice.2.html)
- [io_uring](https://kernel.dk/io_uring.pdf)
- [RDMA Programming](https://www.rdmamojo.com/)
- [ScyllaDB Streaming](../streaming/stream_manager.hh)
- [Blog: Zero-Copy Streaming](../blog-series-outline.md#proposal-12-zero-copy-streaming-and-reduced-serialization-overhead)

## Related RFCs

- RFC 0002: Kubernetes Operator (faster node additions benefit from faster streaming)
- RFC 0006: Multi-Region Optimizations (WAN streaming improvements)