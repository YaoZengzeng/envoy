#pragma once

#include "source/common/common/hash.h"
#include "source/server/hot_restarting_base.h"

namespace Envoy {
namespace Server {

/**
 * The parent half of hot restarting. Listens for requests and commands from the child.
 * This outer class only handles evented socket I/O. The actual hot restart logic lives in
 * HotRestartingParent::Internal.
 * hot restarting的parent部分，监听来自child的requests以及commands
 * 这个outer class只处理evented socket I/O，真正的hot restart逻辑位于HotRestartingParent::Internal
 */
class HotRestartingParent : HotRestartingBase {
public:
  HotRestartingParent(int base_id, int restart_epoch, const std::string& socket_path,
                      mode_t socket_mode);
  void initialize(Event::Dispatcher& dispatcher, Server::Instance& server);
  void shutdown();

  // The hot restarting parent's hot restart logic. Each function is meant to be called to fulfill a
  // request from the child for that action.
  // hot restart逻辑的parent部分，每个函数都用于被来自child的请求调用，用于对应的行为
  class Internal {
  public:
    explicit Internal(Server::Instance* server);
    // Return value is the response to return to the child.
    // 返回值是发送给child的response
    envoy::HotRestartMessage shutdownAdmin();
    // Return value is the response to return to the child.
    envoy::HotRestartMessage
    getListenSocketsForChild(const envoy::HotRestartMessage::Request& request);
    // 'stats' is a field in the reply protobuf to be sent to the child, which we should populate.
    // 'stats'是发送给child的reply protobuf中的一个字段，这是我们应该填充的
    void exportStatsToChild(envoy::HotRestartMessage::Reply::Stats* stats);
    void recordDynamics(envoy::HotRestartMessage::Reply::Stats* stats, const std::string& name,
                        Stats::StatName stat_name);
    void drainListeners();

  private:
    // 内部是一个server实例
    Server::Instance* const server_{};
  };

private:
  void onSocketEvent();

  const int restart_epoch_;
  sockaddr_un child_address_;
  Event::FileEventPtr socket_event_;
  std::unique_ptr<Internal> internal_;
};

} // namespace Server
} // namespace Envoy
