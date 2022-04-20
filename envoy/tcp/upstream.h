#pragma once

#include "envoy/buffer/buffer.h"
#include "envoy/extensions/filters/network/tcp_proxy/v3/tcp_proxy.pb.h"
#include "envoy/stream_info/stream_info.h"
#include "envoy/tcp/conn_pool.h"
#include "envoy/upstream/upstream.h"

namespace Envoy {

namespace Upstream {
class LoadBalancerContext;
class ThreadLocalCluster;
} // namespace Upstream

namespace TcpProxy {

class GenericConnectionPoolCallbacks;
class GenericUpstream;

// An API for wrapping either a TCP or an HTTP connection pool.
// 对于一个TCP或者HTTP连接池的API的封装
class GenericConnPool : public Logger::Loggable<Logger::Id::router> {
public:
  virtual ~GenericConnPool() = default;

  /**
   * Called to create a TCP connection or HTTP stream for "CONNECT" streams.
   * 为"CONNECT" streams创建一个TCP连接或者HTTP stream
   *
   * The implementation is then responsible for calling either onGenericPoolReady or
   * onGenericPoolFailure on the supplied GenericConnectionPoolCallbacks.
   * 这个接口的实现负责调用onGenericPoolReady或者onGenericPoolFailure，在提供的GenericConnectionPoolCallbacks上
   *
   * @param callbacks callbacks to communicate stream failure or creation on.
   */
  virtual void newStream(GenericConnectionPoolCallbacks& callbacks) PURE;
};

// An API for the UpstreamRequest to get callbacks from either an HTTP or TCP
// connection pool.
// 一个API用于UpstreamRequest从一个HTTP或者TCP连接池中获取callbacks
class GenericConnectionPoolCallbacks {
public:
  virtual ~GenericConnectionPoolCallbacks() = default;

  /**
   * Called when GenericConnPool::newStream has established a new stream.
   *
   * @param info supplies the stream info object associated with the upstream connection.
   * @param upstream supplies the generic upstream for the stream.
   * @param host supplies the description of the host that will carry the request.
   * @param upstream_local_address supplies the local address of the upstream connection.
   * @param ssl_info supplies the ssl information of the upstream connection.
   */
  virtual void
  onGenericPoolReady(StreamInfo::StreamInfo* info, std::unique_ptr<GenericUpstream>&& upstream,
                     Upstream::HostDescriptionConstSharedPtr& host,
                     const Network::Address::InstanceConstSharedPtr& upstream_local_address,
                     Ssl::ConnectionInfoConstSharedPtr ssl_info) PURE;

  /**
   * Called to indicate a failure for GenericConnPool::newStream to establish a stream.
   *
   * @param reason supplies the failure reason.
   * @param host supplies the description of the host that caused the failure. This may be nullptr
   *             if no host was involved in the failure (for example overflow).
   */
  virtual void onGenericPoolFailure(ConnectionPool::PoolFailureReason reason,
                                    Upstream::HostDescriptionConstSharedPtr host) PURE;
};

// Interface for a generic Upstream, which can communicate with a TCP or HTTP
// upstream.
// 一个通用的Upstream的接口，可以用来和一个TCP或者HTTP upstream进行交互
class GenericUpstream {
public:
  virtual ~GenericUpstream() = default;

  /**
   * Enable/disable further data from this stream.
   * 使能/禁止对于来自这个stream的进一步读入
   *
   * @param disable true if the stream should be read disabled, false otherwise.
   * @return returns true if the disable is performed, false otherwise
   *         (e.g. if the connection is closed)
   */
  virtual bool readDisable(bool disable) PURE;

  /**
   * Encodes data upstream.
   * 将data编码到upstream
   * @param data supplies the data to encode. The data may be moved by the encoder.
   * @参数data提供了用于编码的数据，data可能被encoder移动
   * @param end_stream supplies whether this is the last data to encode.
   * @参数end_stream表明这是否是最后encode的data
   */
  virtual void encodeData(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * Adds a callback to be called when the data is sent to the kernel.
   * 增加一个callback，在数据被发送到内核的时候被调用
   * @param cb supplies the callback to be called
   */
  virtual void addBytesSentCallback(Network::Connection::BytesSentCb cb) PURE;

  /**
   * Called when an event is received on the downstream connection
   * 当数据从downstream connection被接受到的时候被调用
   * @param event supplies the event which occurred.
   * @return the underlying ConnectionData if the event is not "Connected" and draining
             is supported for this upstream.
   */
  virtual Tcp::ConnectionPool::ConnectionData*
  onDownstreamEvent(Network::ConnectionEvent event) PURE;
};

using GenericConnPoolPtr = std::unique_ptr<GenericConnPool>;

/*
 * A factory for creating generic connection pools.
 * 一个factory用于创建通用的连接池
 */
class GenericConnPoolFactory : public Envoy::Config::TypedFactory {
public:
  ~GenericConnPoolFactory() override = default;

  using TunnelingConfig =
      envoy::extensions::filters::network::tcp_proxy::v3::TcpProxy_TunnelingConfig;

  /*
   * @param thread_local_cluster the thread local cluster to use for conn pool creation.
   * @参数thread_local_cluster用于连接池创建的thread local cluster
   * @param config the tunneling config, if doing connect tunneling.
   * @参数config是tunneling config，如果需要做connect tunneling的话
   * @param context the load balancing context for this connection.
   * @参数context是这个连接的load balancing context
   * @param upstream_callbacks the callbacks to provide to the connection if successfully created.
   * @参数upstream_callbacks是提供给连接的callbacks，如果成功被创建的话
   * @return may be null if there is no cluster with the given name.
   */
  virtual GenericConnPoolPtr
  createGenericConnPool(Upstream::ThreadLocalCluster& thread_local_cluster,
                        const absl::optional<TunnelingConfig>& config,
                        Upstream::LoadBalancerContext* context,
                        Tcp::ConnectionPool::UpstreamCallbacks& upstream_callbacks) const PURE;
};

using GenericConnPoolFactoryPtr = std::unique_ptr<GenericConnPoolFactory>;

} // namespace TcpProxy
} // namespace Envoy
