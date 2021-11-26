#pragma once

#include <memory>

#include "envoy/network/connection.h"

#include "source/common/common/logger.h"

namespace Envoy {
namespace Quic {

// Read ~32k bytes per connection by default, which is about the same as TCP.
static const uint32_t DEFAULT_PACKETS_TO_READ_PER_CONNECTION = 32u;

// A base class of both the client and server connections which keeps stats and
// connection socket.
// 对于client和server连接的基类，保持stats和connection socket
class QuicNetworkConnection : protected Logger::Loggable<Logger::Id::connection> {
public:
  QuicNetworkConnection(Network::ConnectionSocketPtr&& connection_socket);

  virtual ~QuicNetworkConnection();

  // Called by EnvoyQuicSession::setConnectionStats().
  // 设置连接的stats
  void setConnectionStats(const Network::Connection::ConnectionStats& stats) {
    connection_stats_ = std::make_unique<Network::Connection::ConnectionStats>(stats);
  }

  // Called in session Initialize().
  // 在session的Initialize()被调用
  void setEnvoyConnection(Network::Connection& connection) { envoy_connection_ = &connection; }

  const Network::ConnectionSocketPtr& connectionSocket() const {
    return connection_sockets_.back();
  }

  // Needed for ENVOY_CONN_LOG.
  // 用于ENVOY_CONN_LOG
  uint64_t id() const;

protected:
  Network::Connection::ConnectionStats& connectionStats() const { return *connection_stats_; }

  std::vector<Network::ConnectionSocketPtr>& connectionSockets() { return connection_sockets_; }

  void setConnectionSocket(Network::ConnectionSocketPtr&& connection_socket) {
    connection_sockets_.push_back(std::move(connection_socket));
  }

private:
  // TODO(danzh): populate stats.
  std::unique_ptr<Network::Connection::ConnectionStats> connection_stats_;
  // Hosts a list of active sockets, while only the last one is used for writing data.
  // 维护一系列的active sockets, 同时只有最后一个用于写数据
  // Hosts a single default socket upon construction. New sockets can be pushed in later as a result
  // of QUIC connection migration.
  // 在刚刚构建的时候只维护一个默认的socket，新的sockets可以在后面加入，作为QUIC连接迁移的结果
  // TODO(renjietang): Impose an upper limit.
  std::vector<Network::ConnectionSocketPtr> connection_sockets_;
  // Points to an instance of EnvoyQuicServerSession or EnvoyQuicClientSession.
  // 指向EnvoyQuicServerSession或者EnvoyQuicClientSession的一个实例
  Network::Connection* envoy_connection_{nullptr};
};

} // namespace Quic
} // namespace Envoy
