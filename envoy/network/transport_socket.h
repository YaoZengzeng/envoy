#pragma once

#include <vector>

#include "envoy/buffer/buffer.h"
#include "envoy/common/pure.h"
#include "envoy/network/io_handle.h"
#include "envoy/network/post_io_action.h"
#include "envoy/network/proxy_protocol.h"
#include "envoy/ssl/connection.h"

#include "absl/types/optional.h"

namespace Envoy {
namespace Network {

class TransportSocketFactory;
class Connection;
enum class ConnectionEvent;

/**
 * Result of each I/O event.
 */
struct IoResult {
  PostIoAction action_;

  /**
   * Number of bytes processed by the I/O event.
   */
  uint64_t bytes_processed_;

  /**
   * True if an end-of-stream was read from a connection. This
   * can only be true for read operations.
   */
  bool end_stream_read_;
};

/**
 * Callbacks used by transport socket instances to communicate with connection.
 */
class TransportSocketCallbacks {
public:
  virtual ~TransportSocketCallbacks() = default;

  /**
   * @return reference to the IoHandle associated with the connection.
   */
  virtual IoHandle& ioHandle() PURE;

  /**
   * @return const reference to the IoHandle associated with the connection.
   */
  virtual const IoHandle& ioHandle() const PURE;

  /**
   * @return Network::Connection& the connection interface.
   */
  virtual Network::Connection& connection() PURE;

  /**
   * @return bool whether the read buffer should be drained. This is used to enforce yielding for
   *         configured read limits.
   */
  virtual bool shouldDrainReadBuffer() PURE;

  /**
   * Mark the transport socket as readable in order to force a read in a future iteration of the
   * event loop. This is used when yielding following shouldDrainReadBuffer().
   */
  virtual void setTransportSocketIsReadable() PURE;

  /**
   * Raise a connection event to the connection. This can be used by a secure socket (e.g. TLS)
   * to raise a connected event when handshake is done.
   * 生成一个事件到连接，它可以被一个secure socket使用，在握手完成之后生成一个connected event
   * @param event supplies the connection event
   */
  virtual void raiseEvent(ConnectionEvent event) PURE;

  /**
   * If the callbacks' write buffer is not empty, try to drain the buffer.
   * As of 2/20, used by Google.
   */
  virtual void flushWriteBuffer() PURE;
};

/**
 * A transport socket that does actual read / write. It can also do some transformations on
 * the data (e.g. TLS).
 * 一个transport socket真正进行读写，它同时也能在数据上做些转换，例如TLS
 */
class TransportSocket {
public:
  virtual ~TransportSocket() = default;

  /**
   * Called by connection once to initialize the transport socket callbacks that the transport
   * socket should use.
   * 由conneciton调用一次来初始化transport socket callbacks，后面transport socket可以调用
   * @param callbacks supplies the callbacks instance.
   */
  virtual void setTransportSocketCallbacks(TransportSocketCallbacks& callbacks) PURE;

  /**
   * @return std::string the protocol to use as selected by network level negotiation. (E.g., ALPN).
   *         If network level negotiation is not supported by the connection or no protocol
   *         has been negotiated the empty string is returned.
   * @返回std::string，即通过网络层的协商选择使用的协议（例如，ALPN），如果网络级别的协商不由连接支持，或者
   * 没有协议被协商，返回empty string
   */
  virtual std::string protocol() const PURE;

  /**
   * @return std::string the last failure reason occurred on the transport socket. If no failure
   *         has been occurred the empty string is returned.
   */
  virtual absl::string_view failureReason() const PURE;

  /**
   * @return bool whether the socket can be flushed and closed.
   */
  virtual bool canFlushClose() PURE;

  /**
   * Closes the transport socket.
   * 关闭transport socket
   * @param event supplies the connection event that is closing the socket.
   * @参数event提供了关闭socket的连接事件
   */
  virtual void closeSocket(Network::ConnectionEvent event) PURE;

  /**
   * @param buffer supplies the buffer to read to.
   * @return IoResult the result of the read action.
   */
  virtual IoResult doRead(Buffer::Instance& buffer) PURE;

  /**
   * @param buffer supplies the buffer to write from
   * @param end_stream supplies whether this is the end of the stream. If true and all
   *        data in buffer is written, the connection will be half-closed.
   * @return IoResult the result of the write action.
   */
  virtual IoResult doWrite(Buffer::Instance& buffer, bool end_stream) PURE;

  /**
   * Called when underlying transport is established.
   * 当底层的transport被建立的时候调用
   */
  virtual void onConnected() PURE;

  /**
   * @return the const SSL connection data if this is an SSL connection, or nullptr if it is not.
   */
  virtual Ssl::ConnectionInfoConstSharedPtr ssl() const PURE;

  /**
   * Instructs a transport socket to start using secure transport.
   * 命令一个transport socket开始使用secure transport
   * It is up to the caller of this method to manage the coordination between the client
   * and server with regard to when to start secure transport. This is typically done via
   * some signal message. See STARTTLS for an example of such negotiation.
   * 由这个方法的调用者来管理client和server的协同，关于什么时候开始secure transport
   * 这通常由一些signal message来完成，查看STARTTLS作为这种协商的一个例子
   * Note: Not all transport sockets support such operation.
   * 注意：不是所有transport sockets都支持这类操作
   * @return boolean indicating if the transport socket was able to start secure transport.
   */
  virtual bool startSecureTransport() PURE;
};

using TransportSocketPtr = std::unique_ptr<TransportSocket>;

/**
 * Options for creating transport sockets.
 */
class TransportSocketOptions {
public:
  virtual ~TransportSocketOptions() = default;

  /**
   * @return the const optional server name to set in the transport socket, for example SNI for
   *         SSL, regardless of the upstream cluster configuration. Filters that influence
   *         upstream connection selection, such as tcp_proxy, should take this option into account
   *         and should pass it through to the connection pool to ensure the correct endpoints are
   *         selected and the upstream connection is set up accordingly.
   */
  virtual const absl::optional<std::string>& serverNameOverride() const PURE;

  /**
   * @return the optional overridden SAN names to verify, if the transport socket supports SAN
   *         verification.
   */
  virtual const std::vector<std::string>& verifySubjectAltNameListOverride() const PURE;

  /**
   * The application protocols to use when negotiating an upstream connection. When an application
   * protocol override is provided, it will *always* be used.
   * @return the optional overridden application protocols.
   */
  virtual const std::vector<std::string>& applicationProtocolListOverride() const PURE;

  /**
   * The application protocol(s) to use when negotiating an upstream connection and no other
   * application protocol has been configured. Both
   * TransportSocketOptions::applicationProtocolListOverride and application protocols configured
   * in the CommonTlsContext on the Cluster will take precedence.
   *
   * Note that this option is intended for intermediate code (e.g. the HTTP connection pools) to
   * specify a default ALPN when no specific values are specified elsewhere. As such, providing a
   * value here might not make sense prior to load balancing.
   * @return the optional fallback(s) for application protocols, for when they are not specified in
   *         the TLS configuration.
   */
  virtual const std::vector<std::string>& applicationProtocolFallback() const PURE;

  /**
   * @return optional PROXY protocol address information.
   */
  virtual absl::optional<Network::ProxyProtocolData> proxyProtocolOptions() const PURE;

  /**
   * @param key supplies a vector of bytes to which the option should append hash key data that will
   *        be used to separate connections based on the option. Any data already in the key vector
   *        must not be modified.
   * @参数key提供了一个bytes数组，option会给它扩展hash key data，它会基于option对区分连接
   * @任何已经在数组中的数据都不能被修改
   * @param factory supplies the factor which will be used for creating the transport socket.
   * @参数factory提供了factory用于创建transport socket
   */
  virtual void hashKey(std::vector<uint8_t>& key,
                       const Network::TransportSocketFactory& factory) const PURE;
};

using TransportSocketOptionsConstSharedPtr = std::shared_ptr<const TransportSocketOptions>;

/**
 * A factory for creating transport socket. It will be associated to filter chains and clusters.
 * 一个factory用于创建transport socket，它会和filter chains以及clusters进行关联
 */
class TransportSocketFactory {
public:
  virtual ~TransportSocketFactory() = default;

  /**
   * @return bool whether the transport socket implements secure transport.
   * @返回transport socket是否支持了安全传输
   */
  virtual bool implementsSecureTransport() const PURE;

  /**
   * @param options for creating the transport socket
   * @return Network::TransportSocketPtr a transport socket to be passed to connection.
   * @返回Network::TransportSocketPtr，即一个transport socket用于传递给连接
   */
  virtual TransportSocketPtr
  createTransportSocket(TransportSocketOptionsConstSharedPtr options) const PURE;

  /**
   * @return bool whether the transport socket will use proxy protocol options.
   */
  virtual bool usesProxyProtocolOptions() const PURE;

  /**
   * Returns true if the transport socket created by this factory supports some form of ALPN
   * negotiation.
   * 返回true，如果这个factory创建的transport socket支持某种形式的ALPN negotiation
   */
  virtual bool supportsAlpn() const { return false; }
};

using TransportSocketFactoryPtr = std::unique_ptr<TransportSocketFactory>;

} // namespace Network
} // namespace Envoy
