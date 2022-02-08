#pragma once

#include <cstdint>
#include <string>

#include "envoy/common/pure.h"
#include "envoy/event/dispatcher.h"
#include "envoy/stats/allocator.h"
#include "envoy/stats/store.h"
#include "envoy/thread/thread.h"

#include "source/server/hot_restart.pb.h"

namespace Envoy {
namespace Server {

class Instance;

/**
 * Abstracts functionality required to "hot" (live) restart the server including code and
 * configuration. Right now this interface assumes a UNIX like socket interface for fd passing
 * but it could be relatively easily swapped with something else if necessary.
 * 对于热重启server所需功能的抽象，包括代码和配置，现在这个接口假设一个类UNIX socket接口用于fd传输
 * 如果必要的话，也能简单地对一些东西进行swapped
 */
class HotRestart {
public:
  struct ServerStatsFromParent {
    uint64_t parent_memory_allocated_ = 0;
    uint64_t parent_connections_ = 0;
  };

  struct AdminShutdownResponse {
    time_t original_start_time_;
    bool enable_reuse_port_default_;
  };

  virtual ~HotRestart() = default;

  /**
   * Shutdown listeners in the parent process if applicable. Listeners will begin draining to
   * clear out old connections.
   * 关闭parent进程中的listeners，如果合适的话，Listeners会开始排干老的连接
   */
  virtual void drainParentListeners() PURE;

  /**
   * Retrieve a listening socket on the specified address from the parent process. The socket will
   * be duplicated across process boundaries.
   * 用特定的地址，从parent process获取一个listening socket，socket会被跨process boundaries重复
   * @param address supplies the address of the socket to duplicate, e.g. tcp://127.0.0.1:5000.
   * @param worker_index supplies the socket/worker index to fetch. When using reuse_port sockets
   *        each socket is fetched individually to ensure no connection loss.
   * @参数worker_index提供了socket/worker索引用于获取，当使用reuse_port sockets，每个socket被单独得获取
   * 从而确保没有连接损失
   * @return int the fd or -1 if there is no bound listen port in the parent.
   */
  virtual int duplicateParentListenSocket(const std::string& address, uint32_t worker_index) PURE;

  /**
   * Initialize the parent logic of our restarter. Meant to be called after initialization of a
   * new child has begun. The hot restart implementation needs to be created early to deal with
   * shared memory, logging, etc. so late initialization of needed interfaces is done here.
   * 初始化我们的restarter的parent logic，这意味着在新的child初始化之后被调用，hot restart实现需要
   * 尽早创建来处理共享内存，日志等等
   */
  virtual void initialize(Event::Dispatcher& dispatcher, Server::Instance& server) PURE;

  /**
   * Shutdown admin processing in the parent process if applicable. This allows admin processing
   * to start up in the new process.
   * 关闭parent process中的admin processing，如果合适的话，这允许admin processing在新的进程中启动
   * @return response if the parent is alive.
   */
  virtual absl::optional<AdminShutdownResponse> sendParentAdminShutdownRequest() PURE;

  /**
   * Tell our parent process to gracefully terminate itself.
   * 告诉我们的parent进程优雅终止自己
   */
  virtual void sendParentTerminateRequest() PURE;

  /**
   * Retrieve stats from our parent process and merges them into stats_store, taking into account
   * the stats values we've already seen transferred.
   * Skips all of the above and returns 0s if there is not currently a parent.
   * @param stats_store the store whose stats will be updated.
   * @param stats_proto the stats values we are updating with.
   * @return special values relating to the "server" stats scope, whose
   *         merging has to be handled by Server::InstanceImpl.
   */
  virtual ServerStatsFromParent mergeParentStatsIfAny(Stats::StoreRoot& stats_store) PURE;

  /**
   * Shutdown the half of our hot restarter that acts as a parent.
   * 关闭我们的hot restarter作为parent的一部分
   */
  virtual void shutdown() PURE;

  /**
   * Return the base id used to generate a domain socket name.
   * 返回用于生成domain socket name的base id
   */
  virtual uint32_t baseId() PURE;

  /**
   * Return the hot restart compatibility version so that operations code can decide whether to
   * perform a full or hot restart.
   * 返回hot restart可兼容的版本，这可以让operations code决定是否执行full hot restart
   */
  virtual std::string version() PURE;

  /**
   * @return Thread::BasicLockable& a lock for logging.
   */
  virtual Thread::BasicLockable& logLock() PURE;

  /**
   * @return Thread::BasicLockable& a lock for access logs.
   */
  virtual Thread::BasicLockable& accessLogLock() PURE;
};

/**
 * HotRestartDomainSocketInUseException is thrown during HotRestart construction only when the
 * underlying domain socket is in use.
 */
class HotRestartDomainSocketInUseException : public EnvoyException {
public:
  HotRestartDomainSocketInUseException(const std::string& what) : EnvoyException(what) {}
};

} // namespace Server
} // namespace Envoy
