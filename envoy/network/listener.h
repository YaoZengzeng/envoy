#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "envoy/access_log/access_log.h"
#include "envoy/api/io_error.h"
#include "envoy/common/exception.h"
#include "envoy/common/resource.h"
#include "envoy/config/core/v3/base.pb.h"
#include "envoy/config/listener/v3/udp_listener_config.pb.h"
#include "envoy/config/typed_metadata.h"
#include "envoy/init/manager.h"
#include "envoy/network/connection.h"
#include "envoy/network/connection_balancer.h"
#include "envoy/network/listen_socket.h"
#include "envoy/network/udp_packet_writer_handler.h"
#include "envoy/stats/scope.h"

#include "source/common/common/interval_value.h"

namespace Envoy {
namespace Network {

class ActiveUdpListenerFactory;
class UdpListenerWorkerRouter;

class ListenSocketFactory;
using ListenSocketFactoryPtr = std::unique_ptr<ListenSocketFactory>;

/**
 * ListenSocketFactory is a member of ListenConfig to provide listen socket.
 * ListenSocketFactory是ListenConfig的一个成员，用于提供listen socket
 * Listeners created from the same ListenConfig instance have listening sockets
 * provided by the same ListenSocketFactory instance.
 * 由同一个ListenConfig创建的Listeners有着同一个ListenSocketFactory实例提供的Listening sockets
 */
class ListenSocketFactory {
public:
  virtual ~ListenSocketFactory() = default;

  /**
   * Called during actual listener creation.
   * 在真正的listener创建过程中被调用
   * @param worker_index supplies the worker index to get the socket for. All sockets are created
   *        ahead of time.
   * @参数worker_index提供了获取socket的worker index，所有的sockets都提前创建
   * @return the socket to be used for a certain listener, which might be shared
   * with other listeners of the same config on other worker threads.
   * @返回用于创建特定listener的socket，它可以被在其他worker threads，但是有着同样配置的listeners共享
   */
  virtual SocketSharedPtr getListenSocket(uint32_t worker_index) PURE;

  /**
   * @return the type of the socket getListenSocket() returns.
   */
  virtual Socket::Type socketType() const PURE;

  /**
   * @return the listening address of the socket getListenSocket() returns. Before getListenSocket()
   * is called, the return value might has 0 as port number if the config doesn't specify it.
   */
  virtual const Address::InstanceConstSharedPtr& localAddress() const PURE;

  /**
   * Clone this socket factory so it can be used by a new listener (e.g., if the address is shared).
   * 克隆这个socket factory，这样它可以被一个新的listener使用（如果地址是共享的）
   */
  virtual ListenSocketFactoryPtr clone() const PURE;

  /**
   * Close all sockets. This is used during draining scenarios.
   * 关闭所有的sockets，这用于draining场景
   */
  virtual void closeAllSockets() PURE;

  /**
   * Perform any initialization that must occur immediately prior to using the listen socket on
   * workers. For example, the actual listen() call, post listen socket options, etc. This is done
   * so that all error handling can occur on the main thread and the gap between performing these
   * actions and using the socket is minimized.
   * 执行任何在workers中使用listener socket的初始化操作，例如，真正的listen()调用，发送listen socket options等待
   * 这样所有的错误处理都能在main thread中完成，执行这些actions和使用sockets的gap就会变小
   */
  virtual void doFinalPreWorkerInit() PURE;
};

/**
 * Configuration for a UDP listener.
 * 一个UDP listener的配置
 */
class UdpListenerConfig {
public:
  virtual ~UdpListenerConfig() = default;

  /**
   * @return factory for creating a listener.
   * @返回factory用于创建listener
   */
  virtual ActiveUdpListenerFactory& listenerFactory() PURE;

  /**
   * @return factory for writing to a UDP socket.
   * @返回factory用于写入一个UDP包
   */
  virtual UdpPacketWriterFactory& packetWriterFactory() PURE;

  /**
   * @return the UdpListenerWorkerRouter for this listener.
   * @返回这个listener的UdpListenerWorkerRouter
   */
  virtual UdpListenerWorkerRouter& listenerWorkerRouter() PURE;

  /**
   * @return the configuration for the listener.
   * @返回这个listener的配置
   */
  virtual const envoy::config::listener::v3::UdpListenerConfig& config() PURE;
};

using UdpListenerConfigOptRef = OptRef<UdpListenerConfig>;

/**
 * Configuration for an internal listener.
 */
class InternalListenerConfig {
public:
  virtual ~InternalListenerConfig() = default;
};

using InternalListenerConfigOptRef = OptRef<InternalListenerConfig>;

/**
 * A configuration for an individual listener.
 * 单个listener的配置
 */
class ListenerConfig {
public:
  virtual ~ListenerConfig() = default;

  /**
   * @return FilterChainManager& the factory for adding and searching through configured
   *         filter chains.
   * @返回FilterChainManager&，工厂用于增加以及搜索配置的filter chains
   */
  virtual FilterChainManager& filterChainManager() PURE;

  /**
   * @return FilterChainFactory& the factory for setting up the filter chain on a new
   *         connection.
   * @返回FilterChainFactory&，用于在一个新的连接上创建filter chain
   */
  virtual FilterChainFactory& filterChainFactory() PURE;

  /**
   * @return ListenSocketFactory& the factory to create listen socket.
   * @返回ListenSocketFactory&，即用于创建listen socket的factory
   */
  virtual ListenSocketFactory& listenSocketFactory() PURE;

  /**
   * @return bool specifies whether the listener should actually listen on the port.
   *         A listener that doesn't listen on a port can only receive connections
   *         redirected from other listeners.
   */
  virtual bool bindToPort() PURE;

  /**
   * @return bool if a connection should be handed off to another Listener after the original
   *         destination address has been restored. 'true' when 'use_original_dst' flag in listener
   *         configuration is set, false otherwise.
   * @返回布尔值表明是否应该在original destination address被重置以后，将连接交给另一个listener
   * 返回'true'，如果在listener的配置中'use_original_dst'的flag设置了，否则返回false
   */
  virtual bool handOffRestoredDestinationConnections() const PURE;

  /**
   * @return uint32_t providing a soft limit on size of the listener's new connection read and
   * write buffers.
   */
  virtual uint32_t perConnectionBufferLimitBytes() const PURE;

  /**
   * @return std::chrono::milliseconds the time to wait for all listener filters to complete
   *         operation. If the timeout is reached, the accepted socket is closed without a
   *         connection being created unless continueOnListenerFiltersTimeout() returns true.
   *         0 specifies a disabled timeout.
   */
  virtual std::chrono::milliseconds listenerFiltersTimeout() const PURE;

  /**
   * @return bool whether the listener should try to create a connection when listener filters
   *         time out.
   * @返回是否listener应该试着创建一个新的连接，当listener filters超时的时候
   */
  virtual bool continueOnListenerFiltersTimeout() const PURE;

  /**
   * @return Stats::Scope& the stats scope to use for all listener specific stats.
   */
  virtual Stats::Scope& listenerScope() PURE;

  /**
   * @return uint64_t the tag the listener should use for connection handler tracking.
   */
  virtual uint64_t listenerTag() const PURE;

  /**
   * @return const std::string& the listener's name.
   */
  virtual const std::string& name() const PURE;

  /**
   * @return the UDP configuration for the listener IFF it is a UDP listener.
   * @返回listener的UDP配置，如果这是一个UDP listener
   */
  virtual UdpListenerConfigOptRef udpListenerConfig() PURE;

  /**
   * @return the internal configuration for the listener IFF it is an internal listener.
   */
  virtual InternalListenerConfigOptRef internalListenerConfig() PURE;

  /**
   * @return traffic direction of the listener.
   * @返回listener的流量方向
   */
  virtual envoy::config::core::v3::TrafficDirection direction() const PURE;

  /**
   * @return the connection balancer for this listener. All listeners have a connection balancer,
   *         though the implementation may be a NOP balancer.
   * @返回这个listener的connection balancer，所有的listeners有一个connection balancer，尽管有的实现可能是
   * 一个NOP balancer
   */
  virtual ConnectionBalancer& connectionBalancer() PURE;

  /**
   * Open connection resources for this listener.
   */
  virtual ResourceLimit& openConnections() PURE;

  /**
   * @return std::vector<AccessLog::InstanceSharedPtr> access logs emitted by the listener.
   */
  virtual const std::vector<AccessLog::InstanceSharedPtr>& accessLogs() const PURE;

  /**
   * @return pending connection backlog for TCP listeners.
   */
  virtual uint32_t tcpBacklogSize() const PURE;

  /**
   * @return init manager of the listener.
   */
  virtual Init::Manager& initManager() PURE;

  /**
   * @return bool whether the listener should avoid blocking connections based on the globally set
   * limit.
   */
  virtual bool ignoreGlobalConnLimit() const PURE;
};

/**
 * Callbacks invoked by a listener.
 * 由一个listener调用的callbacks
 */
class TcpListenerCallbacks {
public:
  virtual ~TcpListenerCallbacks() = default;

  /**
   * Called when a new connection is accepted.
   * 当一个新的连接被接收的时候被调用
   * @param socket supplies the socket that is moved into the callee.
   */
  virtual void onAccept(ConnectionSocketPtr&& socket) PURE;

  enum class RejectCause {
    GlobalCxLimit,
    OverloadAction,
  };
  /**
   * Called when a new connection is rejected.
   * 当一个新的连接被拒绝的时候调用
   */
  virtual void onReject(RejectCause cause) PURE;
};

/**
 * Utility struct that encapsulates the information from a udp socket's recvmmsg call.
 * 工具结构用于封装一个来自udp socket的recvmmsg调用的信息
 */
struct UdpRecvData {
  struct LocalPeerAddresses {
    bool operator==(const LocalPeerAddresses& rhs) const {
      // TODO(mattklein123): Implement a hash directly on Address that does not use strings.
      return local_->asStringView() == rhs.local_->asStringView() &&
             peer_->asStringView() == rhs.peer_->asStringView();
    }

    template <typename H> friend H AbslHashValue(H h, const LocalPeerAddresses& addresses) {
      // TODO(mattklein123): Implement a hash directly on Address that does not use strings.
      return H::combine(std::move(h), addresses.local_->asStringView(),
                        addresses.peer_->asStringView());
    }

    Address::InstanceConstSharedPtr local_;
    Address::InstanceConstSharedPtr peer_;
  };

  LocalPeerAddresses addresses_;
  Buffer::InstancePtr buffer_;
  MonotonicTime receive_time_;
};

/**
 * Encapsulates the information needed to send a udp packet to a target
 * 封装需要的信息用于发送一个udp packet到target
 */
struct UdpSendData {
  const Address::Ip* local_ip_;
  const Address::Instance& peer_address_;

  // The buffer is a reference so that it can be reused by the sender to send different
  // messages
  // 这个buffer是一个引用，因此它可以被sender重用来发送不同的messages
  Buffer::Instance& buffer_;
};

/**
 * UDP listener callbacks.
 */
class UdpListenerCallbacks {
public:
  virtual ~UdpListenerCallbacks() = default;

  /**
   * Called whenever data is received by the underlying udp socket.
   * 当数据从底层的udp socket被接收时调用
   * TODO(danzh2010): Consider returning a value to indicate if more work is to
   * be done in the next event loop due to a limit on how much processing is
   * allowed in each event loop.
   *
   * @param data UdpRecvData from the underlying socket.
   */
  virtual void onData(UdpRecvData&& data) PURE;

  /**
   * Called whenever datagrams are dropped due to overflow or truncation.
   * 当datagrams因为overflow活着truncation被丢弃的时候调用
   * @param dropped supplies the number of dropped datagrams.
   */
  virtual void onDatagramsDropped(uint32_t dropped) PURE;

  /**
   * Called when the underlying socket is ready for read, before onData() is
   * called. Called only once per event loop, even if followed by multiple
   * onData() calls.
   * 当底层的socket准备好被读取的时候被调用，在onData()调用之前，只在每个event loop
   * 被调用一次，即使后面跟着多个onData()调用
   *
   */
  virtual void onReadReady() PURE;

  /**
   * Called when the underlying socket is ready for write.
   * 当底层的socket准备好写入的时候被调用
   *
   * @param socket Underlying server socket for the listener.
   *
   * TODO(conqerAtapple): Maybe we need a UdpWriter here instead of Socket.
   */
  virtual void onWriteReady(const Socket& socket) PURE;

  /**
   * Called when there is an error event in the receive data path.
   * The send side error is a return type on the send method.
   *
   * @param error_code supplies the received error on the listener.
   */
  virtual void onReceiveError(Api::IoError::IoErrorCode error_code) PURE;

  /**
   * Returns the pointer to the udp_packet_writer associated with the
   * UdpListenerCallback
   * 返回指向udp_packet_writer的pointer，和UdpListenerCallback相关
   */
  virtual UdpPacketWriter& udpPacketWriter() PURE;

  /**
   * Returns the index of this worker, in the range of [0, concurrency).
   */
  virtual uint32_t workerIndex() const PURE;

  /**
   * Called whenever data is received on the underlying udp socket, on
   * the destination worker for the datagram according to ``destination()``.
   * 当data在底层的udp socket接收到的时候被调用，根据`destination()`函数决定destination worker
   */
  virtual void onDataWorker(Network::UdpRecvData&& data) PURE;

  /**
   * Posts ``data`` to be delivered on this worker.
   * 将``data``发送到这个worker
   */
  virtual void post(Network::UdpRecvData&& data) PURE;

  /**
   * An estimated number of UDP packets this callback expects to process in current read event.
   */
  virtual size_t numPacketsExpectedPerEventLoop() const PURE;
};

using UdpListenerCallbacksOptRef = absl::optional<std::reference_wrapper<UdpListenerCallbacks>>;

/**
 * An abstract socket listener. Free the listener to stop listening on the socket.
 * 一个抽象的socket listener，释放listener来停止在socket进行监听
 */
class Listener {
public:
  virtual ~Listener() = default;

  /**
   * Temporarily disable accepting new connections.
   * 暂时停止接收新的连接
   */
  virtual void disable() PURE;

  /**
   * Enable accepting new connections.
   */
  virtual void enable() PURE;

  /**
   * Set the fraction of incoming connections that will be closed immediately
   * after being opened.
   * 设置一个比例，接收到的连接在打开之后会被立即关闭
   */
  virtual void setRejectFraction(UnitFloat reject_fraction) PURE;
};

using ListenerPtr = std::unique_ptr<Listener>;

/**
 * A UDP listener interface.
 * 一个UDP listener的接口
 */
class UdpListener : public virtual Listener {
public:
  ~UdpListener() override = default;

  /**
   * @return Event::Dispatcher& the dispatcher backing this listener.
   * @返回这个listener背后的Event::Dispatcher&
   */
  virtual Event::Dispatcher& dispatcher() PURE;

  /**
   * @return the local address of the socket.
   */
  virtual const Network::Address::InstanceConstSharedPtr& localAddress() const PURE;

  /**
   * Send data through the underlying udp socket. If the send buffer of the socket FD is full, an
   * error code is returned.
   * 通过底层的udp socket发送数据，如果socket FD已经满了，则返回一个error
   * TODO(sumukhs): We do not currently handle max MTU size of the datagram. Determine if we could
   * expose the path MTU information to the caller.
   *
   * @param data Supplies the data to send to a target using udp.
   * @return the error code of the underlying send api. On successfully sending 'n' bytes, the
   * underlying buffers in the data  are drained by 'n' bytes. The remaining can be retried by the
   * sender.
   */
  virtual Api::IoCallUint64Result send(const UdpSendData& data) PURE;

  /**
   * Flushes out remaining buffered data since last call of send().
   * This is a no-op if the implementation doesn't buffer data while sending.
   * Flushes out所有缓存的数据，从上次调用send()之后
   * 这是一个no-op，如果具体的实现在发送的时候没有缓存数据
   *
   * @return the error code of the underlying flush api.
   */
  virtual Api::IoCallUint64Result flush() PURE;

  /**
   * Make this listener readable at the beginning of the next event loop.
   * 将listener标记为可读，在下一次event loop的开始
   */
  virtual void activateRead() PURE;
};

using UdpListenerPtr = std::unique_ptr<UdpListener>;

/**
 * Internal listener callbacks.
 */
class InternalListener {
public:
  virtual ~InternalListener() = default;

  /**
   * Called when a new connection is accepted.
   * @param socket supplies the socket that is moved into the callee.
   */
  virtual void onAccept(ConnectionSocketPtr&& socket) PURE;
};
using InternalListenerOptRef = OptRef<InternalListener>;

/**
 * The query interface of the registered internal listener callbacks.
 * 对于注册的internal listener callbacks的查询接口
 */
class InternalListenerManager {
public:
  virtual ~InternalListenerManager() = default;

  /**
   * Return the internal listener callbacks binding the listener address.
   * 返回绑定listener address的internal listener callbacks
   *
   * @param listen_address the internal address of the expected internal listener.
   */
  virtual InternalListenerOptRef
  findByAddress(const Address::InstanceConstSharedPtr& listen_address) PURE;
};

using InternalListenerManagerOptRef =
    absl::optional<std::reference_wrapper<InternalListenerManager>>;

/**
 * Handles delivering datagrams to the correct worker.
 * 处理将datagrams发送到正确的worker
 */
class UdpListenerWorkerRouter {
public:
  virtual ~UdpListenerWorkerRouter() = default;

  /**
   * Registers a worker's callbacks for this listener. This worker must accept
   * packets until it calls ``unregisterWorker``.
   * 注册一个worker的回调函数，用于这个listener，这个worker必须接收packets，直到它调用``unregisterWorker``
   */
  virtual void registerWorkerForListener(UdpListenerCallbacks& listener) PURE;

  /**
   * Unregisters a worker's callbacks for this listener.
   * 从这个listener unregisters一个worker的callbacks
   */
  virtual void unregisterWorkerForListener(UdpListenerCallbacks& listener) PURE;

  /**
   * Deliver ``data`` to the correct worker by calling ``onDataWorker()``
   * or ``post()`` on one of the registered workers.
   * 传递``data``到正确的worker，通过调用``onDataWorker()``或者``post()``函数
   * 在某个已经注册的workers之上
   */
  virtual void deliver(uint32_t dest_worker_index, UdpRecvData&& data) PURE;
};

using UdpListenerWorkerRouterPtr = std::unique_ptr<UdpListenerWorkerRouter>;

/**
 * Base class for all listener typed metadata factories.
 */
class ListenerTypedMetadataFactory : public Envoy::Config::TypedMetadataFactory {};

} // namespace Network
} // namespace Envoy
