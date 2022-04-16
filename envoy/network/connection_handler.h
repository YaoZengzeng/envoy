#pragma once

#include <cstdint>
#include <memory>

#include "envoy/network/connection.h"
#include "envoy/network/connection_balancer.h"
#include "envoy/network/filter.h"
#include "envoy/network/listen_socket.h"
#include "envoy/network/listener.h"
#include "envoy/ssl/context.h"

#include "source/common/common/interval_value.h"

namespace Envoy {
namespace Network {

/**
 * Abstract connection handler.
 * 对于connection handler的抽象
 */
class ConnectionHandler {
public:
  virtual ~ConnectionHandler() = default;

  /**
   * @return uint64_t the number of active connections owned by the handler.
   * @返回这个handler拥有的active connections的数目
   */
  virtual uint64_t numConnections() const PURE;

  /**
   * Increment the return value of numConnections() by one.
   * TODO(mattklein123): re-visit the connection accounting interface. Make TCP
   * listener to do accounting through these interfaces instead of directly
   * access the counter.
   */
  virtual void incNumConnections() PURE;

  /**
   * Decrement the return value of numConnections() by one.
   */
  virtual void decNumConnections() PURE;

  /**
   * Adds a listener to the handler, optionally replacing the existing listener.
   * 在handler中增加一个listener，可选地替代已经存在的listener
   * @param overridden_listener tag of the existing listener. nullopt if no previous listener.
   * @param config listener configuration options.
   */
  virtual void addListener(absl::optional<uint64_t> overridden_listener,
                           ListenerConfig& config) PURE;

  /**
   * Remove listeners using the listener tag as a key. All connections owned by the removed
   * listeners will be closed.
   * 用listener tag作为key，移除listeners，被移除的listeners所有的连接都会被关闭
   * @param listener_tag supplies the tag passed to addListener().
   */
  virtual void removeListeners(uint64_t listener_tag) PURE;

  /**
   * Remove the filter chains and the connections in the listener. All connections owned
   * by the filter chains will be closed. Once all the connections are destroyed(connections
   * could be deferred deleted!), invoke the completion.
   * 移除listener中的filter chains以及连接，filter chains所拥有的所有连接都会被关闭，一旦所有连接都被销毁
   * 调用completion
   * @param listener_tag supplies the tag passed to addListener().
   * @param filter_chains supplies the filter chains to be removed.
   */
  virtual void removeFilterChains(uint64_t listener_tag,
                                  const std::list<const FilterChain*>& filter_chains,
                                  std::function<void()> completion) PURE;

  /**
   * Stop listeners using the listener tag as a key. This will not close any connections and is used
   * for draining.
   * @param listener_tag supplies the tag passed to addListener().
   */
  virtual void stopListeners(uint64_t listener_tag) PURE;

  /**
   * Stop all listeners. This will not close any connections and is used for draining.
   * 停止所有的listeners，这不会关闭任何的连接并且用于draining
   */
  virtual void stopListeners() PURE;

  /**
   * Disable all listeners. This will not close any connections and is used to temporarily
   * stop accepting connections on all listeners.
   */
  virtual void disableListeners() PURE;

  /**
   * Enable all listeners. This is used to re-enable accepting connections on all listeners
   * after they have been temporarily disabled.
   */
  virtual void enableListeners() PURE;

  /**
   * Set the fraction of connections the listeners should reject.
   * @param reject_fraction a value between 0 (reject none) and 1 (reject all).
   */
  virtual void setListenerRejectFraction(UnitFloat reject_fraction) PURE;

  /**
   * @return the stat prefix used for per-handler stats.
   */
  virtual const std::string& statPrefix() const PURE;

  /**
   * Used by ConnectionHandler to manage listeners.
   * 由ConnectionHandler使用来管理listeners
   */
  class ActiveListener {
  public:
    virtual ~ActiveListener() = default;

    /**
     * @return the tag value as configured.
     */
    virtual uint64_t listenerTag() PURE;

    /**
     * @return the actual Listener object.
     */
    virtual Listener* listener() PURE;

    /**
     * Temporarily stop listening according to implementation's own definition.
     */
    virtual void pauseListening() PURE;

    /**
     * Resume listening according to implementation's own definition.
     */
    virtual void resumeListening() PURE;

    /**
     * Stop listening according to implementation's own definition.
     */
    virtual void shutdownListener() PURE;

    /**
     * Update the listener config.
     * 更新listener的配置
     */
    virtual void updateListenerConfig(Network::ListenerConfig& config) PURE;

    /**
     * Called when the given filter chains are about to be removed.
     * 当给定的filter chains准备被移除的时候调用
     */
    virtual void onFilterChainDraining(
        const std::list<const Network::FilterChain*>& draining_filter_chains) PURE;
  };

  using ActiveListenerPtr = std::unique_ptr<ActiveListener>;

  /**
   * Used by ConnectionHandler to manage UDP listeners.
   * 由ConnectionHandler用于管理UDP listeners
   */
  class ActiveUdpListener : public virtual ActiveListener, public Network::UdpListenerCallbacks {
  public:
    ~ActiveUdpListener() override = default;

    /**
     * Returns the worker index that ``data`` should be delivered to. The return value must be in
     * the range [0, concurrency).
     * 返回``data``应该发送给定的worker的索引，返回值必须在范围[0, concurrency)之间
     */
    virtual uint32_t destination(const Network::UdpRecvData& data) const PURE;
  };

  using ActiveUdpListenerPtr = std::unique_ptr<ActiveUdpListener>;
};

using ConnectionHandlerPtr = std::unique_ptr<ConnectionHandler>;

/**
 * The connection handler from the view of a tcp listener.
 * 从一个tcp listener角度看到的connection handler
 */
class TcpConnectionHandler : public virtual ConnectionHandler {
public:
  virtual Event::Dispatcher& dispatcher() PURE;

  /**
   * Obtain the rebalancer of the tcp listener.
   * 获取tcp listener的rebalancer
   * @param listener_tag supplies the tag of the tcp listener that was passed to addListener().
   * @return BalancedConnectionHandlerOptRef the balancer attached to the listener. `nullopt` if
   * listener doesn't exist or rebalancer doesn't exist.
   */
  virtual BalancedConnectionHandlerOptRef getBalancedHandlerByTag(uint64_t listener_tag) PURE;

  /**
   * Obtain the rebalancer of the tcp listener.
   * 获取tcp listener的rebalancer
   * @param address supplies the address of the tcp listener.
   * @参数address提供了tcp listener的地址
   * @return BalancedConnectionHandlerOptRef the balancer attached to the listener. ``nullopt`` if
   * listener doesn't exist or rebalancer doesn't exist.
   * @返回BalancedConnectionHandlerOptRef和listener绑定的balancer，返回``nullopt``如果listener不存在或者
   * rebalancer不存在
   */
  virtual BalancedConnectionHandlerOptRef
  getBalancedHandlerByAddress(const Network::Address::Instance& address) PURE;
};

/**
 * The connection handler from the view of a udp listener.
 * udp listener视角的connection handler
 */
class UdpConnectionHandler : public virtual ConnectionHandler {
public:
  /**
   * Get the ``UdpListenerCallbacks`` associated with ``listener_tag``. This will be
   * absl::nullopt for non-UDP listeners and for ``listener_tag`` values that have already been
   * removed.
   * 获取和``listener_tag``相关的``UdpListenerCallbacks``
   */
  virtual UdpListenerCallbacksOptRef getUdpListenerCallbacks(uint64_t listener_tag) PURE;
};

/**
 * A registered factory interface to create different kinds of ActiveUdpListener.
 * 一个注册的factory接口用于创建不同类型的ActiveUdpListener
 */
class ActiveUdpListenerFactory {
public:
  virtual ~ActiveUdpListenerFactory() = default;

  /**
   * Creates an ActiveUdpListener object and a corresponding UdpListener
   * according to given config.
   * 创建一个ActiveUdpListener对象以及一个相关的UdpListener，根据给定的配置
   * @param worker_index The index of the worker this listener is being created on.
   * @参数worker_index是这个listener会监听的worker的索引
   * @param parent is the owner of the created ActiveListener objects.
   * @参数parent是创建的ActiveListener这个对象的owner
   * @param dispatcher is used to create actual UDP listener.
   * @参数dispatcher用于真正创建UDP listener
   * @param config provides information needed to create ActiveUdpListener and
   * UdpListener objects.
   * @参数config提供信息用于创建ActiveUdpListener以及UdpListener对象
   * @return the ActiveUdpListener created.
   */
  virtual ConnectionHandler::ActiveUdpListenerPtr
  createActiveUdpListener(uint32_t worker_index, UdpConnectionHandler& parent,
                          Event::Dispatcher& dispatcher, Network::ListenerConfig& config) PURE;

  /**
   * @return true if the UDP passing through listener doesn't form stateful connections.
   * @返回true，如果UDP passing through listener不会构建stateful connnections
   */
  virtual bool isTransportConnectionless() const PURE;

  /**
   * @return socket options specific to this factory that should be applied to all sockets.
   * @返回这个factory特定的socket options，应该被施加到所有的sockets中
   */
  virtual const Network::Socket::OptionsSharedPtr& socketOptions() const PURE;
};

using ActiveUdpListenerFactoryPtr = std::unique_ptr<ActiveUdpListenerFactory>;

} // namespace Network
} // namespace Envoy
