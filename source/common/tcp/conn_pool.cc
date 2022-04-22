#include "source/common/tcp/conn_pool.h"

#include <memory>

#include "envoy/event/dispatcher.h"
#include "envoy/event/timer.h"
#include "envoy/upstream/upstream.h"

#include "source/common/stats/timespan_impl.h"
#include "source/common/upstream/upstream_impl.h"

namespace Envoy {
namespace Tcp {

ActiveTcpClient::ActiveTcpClient(Envoy::ConnectionPool::ConnPoolImplBase& parent,
                                 const Upstream::HostConstSharedPtr& host,
                                 uint64_t concurrent_stream_limit)
      // 初始化基类ActiveClient
    : Envoy::ConnectionPool::ActiveClient(parent, host->cluster().maxRequestsPerConnection(),
                                          concurrent_stream_limit),
      parent_(parent) {
  // 创建connection data
  Upstream::Host::CreateConnectionData data = host->createConnection(
                            // 连接池中包含了其中要创建的连接的socket options，transport socket options等等
      parent_.dispatcher(), parent_.socketOptions(), parent_.transportSocketOptions());
  real_host_description_ = data.host_description_;
  connection_ = std::move(data.connection_);
  // 在连接中添加connection callback
  connection_->addConnectionCallbacks(*this);
  // 构建ConnReadFilter，当upstream connection有数据来时，调用它的onData()函数
  read_filter_handle_ = std::make_shared<ConnReadFilter>(*this);
  connection_->addReadFilter(read_filter_handle_);
  connection_->setConnectionStats({host->cluster().stats().upstream_cx_rx_bytes_total_,
                                   host->cluster().stats().upstream_cx_rx_bytes_buffered_,
                                   host->cluster().stats().upstream_cx_tx_bytes_total_,
                                   host->cluster().stats().upstream_cx_tx_bytes_buffered_,
                                   &host->cluster().stats().bind_errors_, nullptr});
  connection_->noDelay(true);
  // 连接upstreams
  connection_->connect();
}

ActiveTcpClient::~ActiveTcpClient() {
  // Handle the case where deferred delete results in the ActiveClient being destroyed before
  // TcpConnectionData. Make sure the TcpConnectionData will not refer to this ActiveTcpClient
  // and handle clean up normally done in clearCallbacks()
  if (tcp_connection_data_) {
    ASSERT(state() == ActiveClient::State::CLOSED);
    tcp_connection_data_->release();
    parent_.onStreamClosed(*this, true);
    parent_.checkForIdleAndCloseIdleConnsIfDraining();
  }
}

void ActiveTcpClient::clearCallbacks() {
  if (state() == Envoy::ConnectionPool::ActiveClient::State::BUSY && parent_.hasPendingStreams()) {
    // tcp client的状态为BUSY并且parent_有pending streams
    auto* pool = &parent_;
    pool->scheduleOnUpstreamReady();
  }
  callbacks_ = nullptr;
  tcp_connection_data_ = nullptr;
  parent_.onStreamClosed(*this, true);
  parent_.checkForIdleAndCloseIdleConnsIfDraining();
}

void ActiveTcpClient::onEvent(Network::ConnectionEvent event) {
  // If this is a newly established TCP connection, readDisable. This is to handle a race condition
  // for TCP for protocols like MySQL where the upstream writes first, and the data needs to be
  // preserved until a downstream connection is associated.
  // This is also necessary for prefetch to be used with such protocols.
  // 如果这是一个新建立的TCP连接，先readDisable，这是用于处理对于MYSQL之类upstream先写的协议的race condition
  // 数据需要被保留，直到有一个downstream连接被关联
  // 对于这类协议，prefetch也是必要的
  if (event == Network::ConnectionEvent::Connected) {
    connection_->readDisable(true);
  }
  // 调用parent_，即ConnPoolImplBase的回调函数
  parent_.onConnectionEvent(*this, connection_->transportFailureReason(), event);
  if (callbacks_) {
    // Do not pass the Connected event to any session which registered during onEvent above.
    // Consumers of connection pool connections assume they are receiving already connected
    // connections.
    // 不要将Connected事件传递给任何在上面的onEvent注册的session，连接池连接的消费者假设他们正在
    // 接收已经connected连接
    if (event != Network::ConnectionEvent::Connected) {
      if (tcp_connection_data_) {
        Envoy::Upstream::reportUpstreamCxDestroyActiveRequest(parent_.host(), event);
      }
      callbacks_->onEvent(event);
      // After receiving a disconnect event, the owner of callbacks_ will likely self-destruct.
      // Clear the pointer to avoid using it again.
      callbacks_ = nullptr;
    }
  }
}

} // namespace Tcp
} // namespace Envoy
