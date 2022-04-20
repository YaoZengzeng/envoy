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
  Default,
  // When a stream is canceled, closes a pending connection if there will still be sufficient
  // connections to serve pending streams. CloseExcess is largely useful for callers that never
  // re-use connections (e.g. by closing rather than releasing connections). Using CloseExcess in
  // this situation guarantees that no idle connections will be held open by the conn pool awaiting
  // a connection stream.
  CloseExcess,
};

/**
 * Handle that allows a pending connection or stream to be canceled before it is completed.
 * Handle允许一个pending connection或者stream被取消，在它完成之后
 */
class Cancellable {
public:
  virtual ~Cancellable() = default;

  /**
   * Cancel the pending connection or stream.
   * 取消pending connection或者stream
   * @param cancel_policy a CancelPolicy that controls the behavior of this cancellation.
   */
  virtual void cancel(CancelPolicy cancel_policy) PURE;
};

/**
 * Controls the behavior when draining a connection pool.
 * 控制排干一个连接池时的行为
 */
enum class DrainBehavior {
  // Starts draining a pool, by gracefully completing all requests and gracefully closing all
  // connections, in preparation for deletion. It is invalid to create new streams or
  // connections from this pool after draining a pool with this behavior.
  // 开始排干一个连接池，通过优雅地完成所有的请求并且优雅地关闭所有的连接，用于准备删除
  // 在用这个行为排干连接池之后，再创建新的streams或者连接都是违法的
  DrainAndDelete,
  // Actively drain all existing connection pool connections. This can be used in cases where
  // the connection pool is not being destroyed, but the caller wishes to make sure that
  // all new streams take place on a new connection. For example, when a health check failure
  // occurs.
  // 积极地排干所有连接池中的连接，这可以用于连接池不是被摧毁，而是调用者希望确保所有的新的streams在
  // 一个新的连接上被创建，例如，当一个健康检查失败的时候
  DrainExistingConnections,
};

/**
 * An instance of a generic connection pool.
 * 一个通用的连接池实例
 */
class Instance {
public:
  virtual ~Instance() = default;

  /**
   * Called when a connection pool has no pending streams, busy connections, or ready connections.
   * 当连接池没有pending streams，busy connections或者ready connections的时候调用
   */
  using IdleCb = std::function<void()>;

  /**
   * Register a callback that gets called when the connection pool is fully idle.
   * 注册一个回调函数，当连接池完全闲置的时候使用
   */
  virtual void addIdleCallback(IdleCb cb) PURE;

  /**
   * Returns true if the pool does not have any connections or pending requests.
   * 返回true，如果连接池没有任何连接或者pending requests的时候调用
   */
  virtual bool isIdle() const PURE;

  /**
   * Drains the connections in a pool.
   * 排干池子中的连接
   * @param drain_behavior A DrainBehavior that controls the behavior of the draining.
   */
  virtual void drainConnections(DrainBehavior drain_behavior) PURE;

  /**
   * @return Upstream::HostDescriptionConstSharedPtr the host for which connections are pooled.
   * @返回Upstream::HostDescriptionConstSharedPtr，即连接池化的host
   */
  virtual Upstream::HostDescriptionConstSharedPtr host() const PURE;

  /**
   * Creates an upstream connection, if existing connections do not meet both current and
   * anticipated load.
   * 创建一个upstream连接，如果已经存在的连接不匹配当前的或者预期的负载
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
