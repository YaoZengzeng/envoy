#pragma once

#include "envoy/common/pure.h"
#include "envoy/http/async_client.h"
#include "envoy/upstream/load_balancer.h"
#include "envoy/upstream/upstream.h"

namespace Envoy {
namespace Upstream {

// HttpPoolData returns information about a given pool as well as a function
// to create streams on that pool.
// HttpPoolData返回一个给定连接池的信息，以及一个函数用来在连接池上创建streams
class HttpPoolData {
public:
  using OnNewStreamFn = std::function<void()>;

  HttpPoolData(OnNewStreamFn on_new_stream, Http::ConnectionPool::Instance* pool)
      : on_new_stream_(on_new_stream), pool_(pool) {}

  /**
   * See documentation of Http::ConnectionPool::Instance.
   */
  Envoy::Http::ConnectionPool::Cancellable*
  newStream(Http::ResponseDecoder& response_decoder,
            Envoy::Http::ConnectionPool::Callbacks& callbacks) {
    on_new_stream_();
    return pool_->newStream(response_decoder, callbacks);
  }
  bool hasActiveConnections() const { return pool_->hasActiveConnections(); };

  /**
   * See documentation of Envoy::ConnectionPool::Instance.
   */
  void addIdleCallback(ConnectionPool::Instance::IdleCb cb) { pool_->addIdleCallback(cb); };

  Upstream::HostDescriptionConstSharedPtr host() const { return pool_->host(); }

private:
  friend class HttpPoolDataPeer;

  OnNewStreamFn on_new_stream_;
  Http::ConnectionPool::Instance* pool_;
};

// Tcp pool returns information about a given pool, as well as a function to
// create connections on that pool.
// Tcp pool返回关于一个给定连接池的信息，以及一个函数用于在这个连接池创建连接
class TcpPoolData {
public:
  using OnNewConnectionFn = std::function<void()>;

  TcpPoolData(OnNewConnectionFn on_new_connection, Tcp::ConnectionPool::Instance* pool)
      : on_new_connection_(on_new_connection), pool_(pool) {}

  // 构建新的连接
  Envoy::Tcp::ConnectionPool::Cancellable*
  newConnection(Envoy::Tcp::ConnectionPool::Callbacks& callbacks) {
    // 调用传入的函数
    on_new_connection_();
    return pool_->newConnection(callbacks);
  }

  Upstream::HostDescriptionConstSharedPtr host() const { return pool_->host(); }

private:
  friend class TcpPoolDataPeer;
  OnNewConnectionFn on_new_connection_;
  // 连接池实例的信息
  Tcp::ConnectionPool::Instance* pool_;
};

/**
 * A thread local cluster instance that can be used for direct load balancing and host set
 * interactions. In general, an instance of ThreadLocalCluster can only be safely used in the
 * direct call context after it is retrieved from the cluster manager. See ClusterManager::get()
 * for more information.
 * 一个thread local cluster实例可以用于直接的负载均衡以及host set交互，一般来说，一个ThreadLocalCluster
 * 的实例只能安全地在直接的call context中使用，在它从cluster manager获取到之后
 */
class ThreadLocalCluster {
public:
  virtual ~ThreadLocalCluster() = default;

  /**
   * @return const PrioritySet& the backing priority set.
   */
  virtual const PrioritySet& prioritySet() PURE;

  /**
   * @return ClusterInfoConstSharedPtr the info for this cluster. The info is safe to store beyond
   * the lifetime of the ThreadLocalCluster instance itself.
   * @返回关于这个cluster的信息，这个信息能够安全地进行存储，超过了ThreadLocalClsuter实例自身的生命周期
   */
  virtual ClusterInfoConstSharedPtr info() PURE;

  /**
   * @return LoadBalancer& the backing load balancer.
   * @返回背后的load balancer
   */
  virtual LoadBalancer& loadBalancer() PURE;

  /**
   * Allocate a load balanced HTTP connection pool for a cluster. This is *per-thread* so that
   * callers do not need to worry about per thread synchronization. The load balancing policy that
   * is used is the one defined on the cluster when it was created.
   * 为cluster申请一个负载均衡的HTTP连接池，这是*每个线程的*，因此调用者不必担心线程同步，负载均衡策略
   * 是在创建cluster时，其中定义的
   *
   * @param priority the connection pool priority.
   * @param downstream_protocol the downstream protocol (if one exists) to use in protocol
   *        selection.
   * @param context the optional load balancer context. Must continue to be
   *        valid until newConnection is called on the pool (if it is to be called).
   * @参数context是可选的load balancer context，必须一致合法，直到newConnection在连接池被调用
   * @return the connection pool data or nullopt if there is no host available in the cluster.
   * @返回连接池的data或者nullopt，如果cluster中没有可用的host
   */
  virtual absl::optional<HttpPoolData>
  httpConnPool(ResourcePriority priority, absl::optional<Http::Protocol> downstream_protocol,
               LoadBalancerContext* context) PURE;

  /**
   * Allocate a load balanced TCP connection pool for a cluster. This is *per-thread* so that
   * callers do not need to worry about per thread synchronization. The load balancing policy that
   * is used is the one defined on the cluster when it was created.
   * 为一个cluster申请一个负载均衡的TCP连接池
   *
   * @param priority the connection pool priority.
   * @参数priority是连接池的优先级
   * @param context the optional load balancer context. Must continue to be
   *        valid until newConnection is called on the pool (if it is to be called).
   * @参数context是可选的load balancer context，必须持续合法，直到newConnection在连接池中被调用
   * @return the connection pool data or nullopt if there is no host available in the cluster.
   * @返回connection pool data或者nullopt，如果在cluster中没有host可用
   */
  virtual absl::optional<TcpPoolData> tcpConnPool(ResourcePriority priority,
                                                  LoadBalancerContext* context) PURE;

  /**
   * Allocate a load balanced TCP connection for a cluster. The created connection is already
   * bound to the correct *per-thread* dispatcher, so no further synchronization is needed. The
   * load balancing policy that is used is the one defined on the cluster when it was created.
   * 为一个cluster分配一个负载均衡的TCP连接，创建的connection已经和正确的*per-thread* dispatcher相绑定 
   * 不需要再进一步同步，使用的负载均衡策略是cluster创建时指定的
   *
   * @param context the optional load balancer context.
   * @return both a connection and the host that backs the connection. Both can be nullptr if there
   *         is no host available in the cluster.
   * @同时返回一个连接以及连接背后的host
   */
  virtual Host::CreateConnectionData tcpConn(LoadBalancerContext* context) PURE;

  /**
   * @return a client that can be used to make async HTTP calls against the given cluster. The
   * client may be backed by a connection pool or by a multiplexed connection. The cluster manager
   * owns the client.
   */
  virtual Http::AsyncClient& httpAsyncClient() PURE;
};

using ThreadLocalClusterOptRef = absl::optional<std::reference_wrapper<ThreadLocalCluster>>;

} // namespace Upstream
} // namespace Envoy
