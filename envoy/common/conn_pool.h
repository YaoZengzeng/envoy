#pragma once

#include "envoy/common/pure.h"
#include "envoy/event/deferred_deletable.h"
#include "envoy/upstream/upstream.h"

namespace Envoy {
namespace ConnectionPool {

/**
 * Controls the behavior of a canceled stream.
 */
enum class CancelPolicy {
  // By default, canceled streams allow a pending connection to complete and become
  // available for a future stream.
  // 默认情况下canceled streams允许一个pending connection结束并且供未来的stream使用
  Default,
  // When a stream is canceled, closes a pending connection if there will still be sufficient
  // connections to serve pending streams. CloseExcess is largely useful for callers that never
  // re-use connections (e.g. by closing rather than releasing connections). Using CloseExcess in
  // this situation guarantees that no idle connections will be held open by the conn pool awaiting
  // a connection stream.
  // 当一个stream被cancel时，关闭一个pending connection，如果仍然有足够的连接用于服务pending streams
  // CloseExcess对于那些不重用连接的callers很有用，在这种情况下使用CloseExcess保证没有空闲的连接会被连接池
  // 维护用于等待一个connection stream
  CloseExcess,
};

/**
 * Handle that allows a pending connection or stream to be canceled before it is completed.
 * Handle运行一个挂起的连接或者stream在完成之前结束
 */
class Cancellable {
public:
  virtual ~Cancellable() = default;

  /**
   * Cancel the pending connection or stream.
   * @param cancel_policy a CancelPolicy that controls the behavior of this cancellation.
   */
  virtual void cancel(CancelPolicy cancel_policy) PURE;
};

/**
 * Controls the behavior when draining a connection pool.
 * 控制排干一个连接池的时候的行为
 */
enum class DrainBehavior {
  // Starts draining a pool, by gracefully completing all requests and gracefully closing all
  // connections, in preparation for deletion. It is invalid to create new streams or
  // connections from this pool after draining a pool with this behavior.
  // 开始排干一个池子，通过优雅地完成所有的请求并且优雅地关闭所有的连接，为删除做准备
  // 在用这个动作排干一个池子之后，再在这个池子里创建新的streams或者连接是非法的
  DrainAndDelete,
  // Actively drain all existing connection pool connections. This can be used in cases where
  // the connection pool is not being destroyed, but the caller wishes to make sure that
  // all new streams take place on a new connection. For example, when a health check failure
  // occurs.
  // 主动地排干所有已经存在的连接池连接，它可以在如下情景使用：连接池没有被摧毁，调用者希望新的streams在
  // 一个新的连接发生，比如，发生了一个健康检查失败
  DrainExistingConnections,
};

/**
 * An instance of a generic connection pool.
 * 一个通用的连接池的实例
 */
class Instance {
public:
  virtual ~Instance() = default;

  /**
   * Called when a connection pool has no pending streams, busy connections, or ready connections.
   */
  using IdleCb = std::function<void()>;

  /**
   * Register a callback that gets called when the connection pool is fully idle.
   */
  virtual void addIdleCallback(IdleCb cb) PURE;

  /**
   * Returns true if the pool does not have any connections or pending requests.
   */
  virtual bool isIdle() const PURE;

  /**
   * Drains the connections in a pool.
   * 排干一个pool中的连接
   * @param drain_behavior A DrainBehavior that controls the behavior of the draining.
   */
  virtual void drainConnections(DrainBehavior drain_behavior) PURE;

  /**
   * @return Upstream::HostDescriptionConstSharedPtr the host for which connections are pooled.
   */
  virtual Upstream::HostDescriptionConstSharedPtr host() const PURE;

  /**
   * Creates an upstream connection, if existing connections do not meet both current and
   * anticipated load.
   * 创建一个upstream连接，如果已经存在的连接不匹配当前的以及预期的负载
   *
   * @return true if a connection was preconnected, false otherwise.
   */
  virtual bool maybePreconnect(float preconnect_ratio) PURE;
};

enum class PoolFailureReason {
  // A resource overflowed and policy prevented a new connection from being created.
  Overflow,
  // A local connection failure took place while creating a new connection.
  LocalConnectionFailure,
  // A remote connection failure took place while creating a new connection.
  RemoteConnectionFailure,
  // A timeout occurred while creating a new connection.
  Timeout,
};

} // namespace ConnectionPool
} // namespace Envoy
