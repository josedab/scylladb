/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/rdma_stream_transport.hh"
#include <seastar/core/seastar.hh>

#ifdef __linux__
#include <dirent.h>
#include <sys/stat.h>
#endif

namespace streaming {

#ifdef SCYLLA_ENABLE_RDMA

future<> rdma_stream_transport::initialize(
        const std::string& remote_addr,
        uint16_t port) {

    // Create RDMA CM ID
    rdma_cm_id* id = nullptr;
    rdma_event_channel* channel = rdma_create_event_channel();
    if (!channel) {
        throw std::runtime_error("Failed to create RDMA event channel");
    }

    if (rdma_create_id(channel, &id, nullptr, RDMA_PS_TCP) != 0) {
        rdma_destroy_event_channel(channel);
        throw std::runtime_error("Failed to create RDMA CM ID");
    }

    _conn.id = id;

    // Create queue pair
    co_await create_queue_pair();

    co_return;
}

future<> rdma_stream_transport::register_sstable_for_rdma(
        sstables::shared_sstable sst) {

    // This is a placeholder implementation
    // Real implementation would:
    // 1. Get SSTable file descriptor
    // 2. Memory-map the file
    // 3. Register the mapped region with InfiniBand HCA

    throw std::runtime_error("RDMA SSTable registration not fully implemented");
}

future<> rdma_stream_transport::stream_sstable_rdma(
        sstables::shared_sstable sst,
        uint64_t offset,
        uint64_t length) {

    if (!_conn.memory_region) {
        throw std::runtime_error("Memory region not registered");
    }

    // Send metadata (small message with RDMA address)
    rdma_transfer_descriptor desc{};
    desc.remote_addr = reinterpret_cast<uint64_t>(_conn.memory_region->addr) + offset;
    desc.rkey = _conn.memory_region->rkey;
    desc.length = length;
    desc.offset = offset;

    co_await send_descriptor(desc);

    // Receiver now RDMA reads directly from our memory
    // Wait for completion notification
    co_await wait_for_rdma_completion(_conn.completion_queue);

    _bytes_transferred += length;
    _rdma_reads++;

    co_return;
}

future<> rdma_stream_transport::rdma_read_remote(
        rdma_transfer_descriptor desc,
        void* local_buffer) {

    if (!_conn.queue_pair) {
        throw std::runtime_error("Queue pair not initialized");
    }

    // Register local buffer if needed
    ibv_mr* local_mr = ibv_reg_mr(
        _conn.id->pd,
        local_buffer,
        desc.length,
        IBV_ACCESS_LOCAL_WRITE);

    if (!local_mr) {
        throw std::runtime_error("Failed to register local memory");
    }

    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(local_buffer);
    sge.length = static_cast<uint32_t>(desc.length);
    sge.lkey = local_mr->lkey;

    ibv_send_wr wr{};
    wr.wr_id = next_wr_id();
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_READ;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.wr.rdma.remote_addr = desc.remote_addr;
    wr.wr.rdma.rkey = desc.rkey;

    ibv_send_wr* bad_wr = nullptr;
    if (ibv_post_send(_conn.queue_pair, &wr, &bad_wr) != 0) {
        ibv_dereg_mr(local_mr);
        throw std::runtime_error("Failed to post RDMA read");
    }

    co_await wait_for_rdma_completion(_conn.completion_queue);

    ibv_dereg_mr(local_mr);
    _rdma_reads++;
    _bytes_transferred += desc.length;

    co_return;
}

future<> rdma_stream_transport::rdma_write_remote(
        const void* local_buffer,
        size_t length,
        rdma_transfer_descriptor remote_desc) {

    // Register local buffer
    ibv_mr* local_mr = ibv_reg_mr(
        _conn.id->pd,
        const_cast<void*>(local_buffer),
        length,
        IBV_ACCESS_LOCAL_WRITE);

    if (!local_mr) {
        throw std::runtime_error("Failed to register local memory");
    }

    ibv_sge sge{};
    sge.addr = reinterpret_cast<uint64_t>(local_buffer);
    sge.length = static_cast<uint32_t>(length);
    sge.lkey = local_mr->lkey;

    ibv_send_wr wr{};
    wr.wr_id = next_wr_id();
    wr.sg_list = &sge;
    wr.num_sge = 1;
    wr.opcode = IBV_WR_RDMA_WRITE;
    wr.send_flags = IBV_SEND_SIGNALED;
    wr.wr.rdma.remote_addr = remote_desc.remote_addr;
    wr.wr.rdma.rkey = remote_desc.rkey;

    ibv_send_wr* bad_wr = nullptr;
    if (ibv_post_send(_conn.queue_pair, &wr, &bad_wr) != 0) {
        ibv_dereg_mr(local_mr);
        throw std::runtime_error("Failed to post RDMA write");
    }

    co_await wait_for_rdma_completion(_conn.completion_queue);

    ibv_dereg_mr(local_mr);
    _rdma_writes++;
    _bytes_transferred += length;

    co_return;
}

future<> rdma_stream_transport::create_queue_pair() {
    if (!_conn.id) {
        throw std::runtime_error("RDMA CM ID not initialized");
    }

    // Create completion queue
    _conn.completion_queue = ibv_create_cq(
        _conn.id->verbs,
        _config.max_send_wr + _config.max_recv_wr,
        nullptr, nullptr, 0);

    if (!_conn.completion_queue) {
        throw std::runtime_error("Failed to create completion queue");
    }

    // Create queue pair
    ibv_qp_init_attr qp_attr{};
    qp_attr.send_cq = _conn.completion_queue;
    qp_attr.recv_cq = _conn.completion_queue;
    qp_attr.qp_type = IBV_QPT_RC;
    qp_attr.cap.max_send_wr = _config.max_send_wr;
    qp_attr.cap.max_recv_wr = _config.max_recv_wr;
    qp_attr.cap.max_send_sge = 1;
    qp_attr.cap.max_recv_sge = 1;

    if (rdma_create_qp(_conn.id, nullptr, &qp_attr) != 0) {
        throw std::runtime_error("Failed to create queue pair");
    }

    _conn.queue_pair = _conn.id->qp;

    co_return;
}

future<> rdma_stream_transport::wait_for_rdma_completion(ibv_cq* cq) {
    ibv_wc wc{};

    // This should be integrated with Seastar's reactor
    // For now, using blocking poll
    while (ibv_poll_cq(cq, 1, &wc) == 0) {
        // Yield to allow other fibers to run
        co_await seastar::sleep(std::chrono::microseconds(1));
    }

    if (wc.status != IBV_WC_SUCCESS) {
        throw std::runtime_error(
            std::string("RDMA operation failed: ") +
            ibv_wc_status_str(wc.status));
    }

    co_return;
}

future<> rdma_stream_transport::send_descriptor(
        const rdma_transfer_descriptor& desc) {

    // Send descriptor over RDMA send/recv or TCP control channel
    // Placeholder implementation
    co_return;
}

future<rdma_transfer_descriptor> rdma_stream_transport::receive_descriptor() {
    // Receive descriptor
    // Placeholder implementation
    rdma_transfer_descriptor desc{};
    co_return desc;
}

// rdma_memory_manager implementation

ibv_mr* rdma_memory_manager::register_memory(
        void* addr,
        size_t length,
        int access_flags) {

    ibv_mr* mr = ibv_reg_mr(_protection_domain, addr, length, access_flags);

    if (mr) {
        _registered_regions.push_back({addr, length, mr});
    }

    return mr;
}

void rdma_memory_manager::deregister_memory(ibv_mr* mr) {
    auto it = std::find_if(_registered_regions.begin(), _registered_regions.end(),
                          [mr](const auto& info) { return info.mr == mr; });

    if (it != _registered_regions.end()) {
        ibv_dereg_mr(it->mr);
        _registered_regions.erase(it);
    }
}

void rdma_memory_manager::cleanup() {
    for (auto& info : _registered_regions) {
        ibv_dereg_mr(info.mr);
    }
    _registered_regions.clear();
}

#endif // SCYLLA_ENABLE_RDMA

// RDMA capability detection (works even without RDMA compiled in)

bool rdma_capabilities::is_rdma_available() {
#ifdef SCYLLA_ENABLE_RDMA
    // Check if InfiniBand devices exist
    auto devices = list_rdma_devices();
    return !devices.empty();
#else
    return false;
#endif
}

std::vector<std::string> rdma_capabilities::list_rdma_devices() {
    std::vector<std::string> devices;

#ifdef __linux__
    // Check /sys/class/infiniband/ for devices
    const char* ib_path = "/sys/class/infiniband";
    DIR* dir = opendir(ib_path);
    if (dir) {
        struct dirent* entry;
        while ((entry = readdir(dir)) != nullptr) {
            if (entry->d_name[0] != '.') {
                devices.push_back(entry->d_name);
            }
        }
        closedir(dir);
    }
#endif

    return devices;
}

std::string rdma_capabilities::get_device_info(const std::string& device_name) {
#ifdef __linux__
    std::string info_path = "/sys/class/infiniband/" + device_name + "/node_desc";
    // Would read device info from sysfs
    return "RDMA device: " + device_name;
#else
    return "RDMA not supported on this platform";
#endif
}

} // namespace streaming
