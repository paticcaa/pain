#include "common/rsm/rsm.h"

#include <braft/raft.h>          // braft::Node braft::StateMachine
#include <braft/storage.h>       // braft::SnapshotWriter
#include <braft/util.h>          // braft::AsyncClosureGuard
#include <brpc/controller.h>     // brpc::Controller
#include <brpc/server.h>         // brpc::Server
#include <butil/sys_byteorder.h> // butil::NetToHost32
#include <fcntl.h>               // open
#include <gflags/gflags.h>       // DEFINE_*
#include <pain/base/plog.h>
#include <sys/types.h> // O_CREAT
#include "common/rsm/container.h"
#include "common/rsm/container_op.h"
#include "common/rsm/op.h"

namespace pain::common {

Rsm::Rsm(const butil::EndPoint& address,
         const std::string& group,
         const braft::NodeOptions& node_options,
         ContainerPtr container) :
    _address(address),
    _group(group),
    _node_options(node_options),
    _node(nullptr),
    _leader_term(-1),
    _container(container) {
    _node_options.fsm = this;
}
Rsm::~Rsm() {
    PLOG_INFO(("desc", "destructor rsm") //
              ("group", _group)          //
              ("address", butil::endpoint2str(_address).c_str()));
    delete _node;
}

int Rsm::start() {
    PLOG_INFO(("desc", "start rsm") //
              ("group", _group)     //
              ("address", butil::endpoint2str(_address).c_str()));
    braft::Node* node = new braft::Node(_group, braft::PeerId(_address));
    if (node->init(_node_options) != 0) {
        LOG(ERROR) << "Fail to init raft node";
        delete node;
        return -1;
    }
    _node = node;
    return 0;
}

bool Rsm::is_leader() const {
    if (_node == nullptr) {
        return false;
    }
    return _leader_term.load(butil::memory_order_acquire) > 0 && _node->is_leader();
}

bool Rsm::has_leader_lease() const {
    if (_node == nullptr) {
        return false;
    }
    braft::LeaderLeaseStatus lease;
    _node->get_leader_lease_status(&lease);
    return lease.state == braft::LEASE_VALID && lease.term == _leader_term.load(butil::memory_order_acquire);
}

void Rsm::shutdown() {
    if (_node != nullptr) {
        _node->shutdown(nullptr);
    }
}

void Rsm::join() {
    if (_node != nullptr) {
        _node->join();
    }
}

void Rsm::apply(const braft::Task& task) {
    if (_node != nullptr) {
        _node->apply(task);
    }
}

void Rsm::on_apply(braft::Iterator& iter) {
    for (; iter.valid(); iter.next()) {
        auto* closure = static_cast<OpClosure*>(iter.done());
        ApplyResult result;
        if (closure != nullptr) {
            result = closure->apply(iter.index());
        } else {
            butil::IOBuf saved_log = iter.data();
            auto op = decode(&saved_log, [rsm = RsmPtr(this)](int32_t version, uint32_t op_type, IOBuf* buf) {
                return decode(version, op_type, buf, rsm);
            });
            if (!op) {
                Status error(PAIN_ERR_IO_ERROR, "Invalid Raft log entry");
                iter.set_error_and_rollback(1, &error);
                return;
            }
            result = op->on_apply(iter.index());
        }
        if (result.fatal) {
            // braft completes this and all remaining closures with the error.
            iter.set_error_and_rollback(1, &result.status);
            return;
        }
        if (closure != nullptr) {
            closure->status() = std::move(result.status);
            braft::AsyncClosureGuard finish(closure);
        }
    }
}

void Rsm::on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done) {
    // Freeze this group at braft's snapshot index until the checkpoint exists.
    brpc::ClosureGuard guard(done);
    std::vector<std::string> files;
    auto status = _container->save_snapshot(writer->get_path(), &files);
    if (!status.ok()) {
        done->status() = status;
        return;
    }
    for (const auto& file : files) {
        if (writer->add_file(file) != 0) {
            done->status().set_error(EIO, "Cannot add snapshot file %s", file.c_str());
            return;
        }
    }
}

int Rsm::on_snapshot_load(braft::SnapshotReader* reader) {
    PLOG_INFO(("desc", "on_snapshot_load"));
    CHECK(!is_leader()) << "Leader is not supposed to load snapshot";
    auto path = reader->get_path();
    auto status = _container->load_snapshot(path);
    if (!status.ok()) {
        PLOG_ERROR(("desc", "fail to load snapshot from ")("path", path)("error", status.error_str()));
        return -1;
    }
    return 0;
}

void Rsm::on_leader_start(int64_t term) {
    _leader_term.store(term, butil::memory_order_release);
    LOG(INFO) << "Node becomes leader";
}
void Rsm::on_leader_stop(const butil::Status& status) {
    _leader_term.store(-1, butil::memory_order_release);
    LOG(INFO) << "Node stepped down : " << status;
}

void Rsm::on_shutdown() {
    LOG(INFO) << "This node is down";
}
void Rsm::on_error(const ::braft::Error& e) {
    LOG(ERROR) << "Met raft error " << e;
}
void Rsm::on_configuration_committed(const ::braft::Configuration& conf) {
    LOG(INFO) << "Configuration of this group is " << conf;
}
void Rsm::on_stop_following(const ::braft::LeaderChangeContext& ctx) {
    LOG(INFO) << "Node stops following " << ctx;
}
void Rsm::on_start_following(const ::braft::LeaderChangeContext& ctx) {
    LOG(INFO) << "Node start following " << ctx;
}

} // namespace pain::common
