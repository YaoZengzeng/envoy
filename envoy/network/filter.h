#pragma once

#include <memory>

#include "envoy/buffer/buffer.h"
#include "envoy/network/listen_socket.h"
#include "envoy/network/transport_socket.h"
#include "envoy/stream_info/stream_info.h"
#include "envoy/upstream/host_description.h"

#include "source/common/protobuf/protobuf.h"

namespace Envoy {

namespace Event {
class Dispatcher;
}

namespace Network {

class Connection;
class ConnectionSocket;
class Socket;
class UdpListener;
struct UdpRecvData;

/**
 * Status codes returned by filters that can cause future filters to not get iterated to.
 */
enum class FilterStatus {
  // Continue to further filters.
  Continue,
  // Stop executing further filters.
  StopIteration
};

/**
 * Callbacks used by individual filter instances to communicate with the filter manager.
 * 由单个的filter instances实例调用来和filter manager进行交互
 */
class NetworkFilterCallbacks {
public:
  virtual ~NetworkFilterCallbacks() = default;

  /**
   * @return the connection that owns this filter.
   * @返回拥有这个filter的connection
   */
  virtual Connection& connection() PURE;

  /**
   * @return Socket the socket the filter is operating on.
   * @返回这个filter正在操作的socket
   */
  virtual const Socket& socket() PURE;
};

/**
 * Callbacks used by individual write filter instances to communicate with the filter manager.
 */
class WriteFilterCallbacks : public virtual NetworkFilterCallbacks {
public:
  ~WriteFilterCallbacks() override = default;

  /**
   * Pass data directly to subsequent filters in the filter chain. This method is used in
   * advanced cases in which a filter needs full control over how subsequent filters view data.
   * Using this method allows a filter to buffer data (or not) and then periodically inject data
   * to subsequent filters, indicating end_stream at an appropriate time.
   * This can be used to implement rate limiting, periodic data emission, etc.
   * 直接将data传递给filter chain后面的filters，这个方法用于高级特性，例如一个filter需要完全的掌控，对于
   * 后面的filters怎么看待data，使用这个方法允许一个filter缓存数据并且阶段性地注入数据到后续的filters，在合适的
   * 时候表明end_stream，它可以用来实现rate limiting，阶段性的数据发射
   *
   * When using this callback, filters should generally move passed in buffer and return
   * FilterStatus::StopIteration from their onWrite() call, since use of this method
   * indicates that a filter does not wish to participate in a standard write flow
   * and will perform any necessary buffering and continuation on its own.
   * 当使用这个callback，filters通常应该在缓冲区中移动传递并且在它们的onWrite()调用返回FilterStatus::StopIteration
   * 因为使用这个方法表明一个filter不想参与到标准的write flow并且会执行任何必要的buffering和continuation
   *
   * @param data supplies the write data to be propagated directly to further filters in the filter
   *             chain.
   * @param end_stream supplies the end_stream status to be propagated directly to further filters
   *                   in the filter chain.
   */
  virtual void injectWriteDataToFilterChain(Buffer::Instance& data, bool end_stream) PURE;
};

/**
 * A write path binary connection filter.
 * connection filter的写路径
 */
class WriteFilter {
public:
  virtual ~WriteFilter() = default;

  /**
   * Called when data is to be written on the connection.
   * 当data被写入连接的时候被调用
   * @param data supplies the buffer to be written which may be modified.
   * @参数data提供了用于写入的缓存，它可能会被修改
   * @param end_stream supplies whether this is the last byte to write on the connection.
   * @参数end_stream提供了这是否是最后一个写入连接的字节
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onWrite(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * Initializes the write filter callbacks used to interact with the filter manager. It will be
   * called by the filter manager a single time when the filter is first registered. Thus, any
   * construction that requires the backing connection should take place in the context of this
   * function.
   *
   * IMPORTANT: No outbound networking or complex processing should be done in this function.
   *            That should be done in the context of ReadFilter::onNewConnection() if needed.
   *
   * @param callbacks supplies the callbacks.
   */
  virtual void initializeWriteFilterCallbacks(WriteFilterCallbacks&) {}
};

using WriteFilterSharedPtr = std::shared_ptr<WriteFilter>;

/**
 * Callbacks used by individual read filter instances to communicate with the filter manager.
 * 由单个read filters instances用于和filter manager进行交互的Callbacks
 */
class ReadFilterCallbacks : public virtual NetworkFilterCallbacks {
public:
  ~ReadFilterCallbacks() override = default;

  /**
   * If a read filter stopped filter iteration, continueReading() can be called to continue the
   * filter chain. The next filter will be called with all currently available data in the read
   * buffer (it will also have onNewConnection() called on it if it was not previously called).
   * 如果一个read filter停止了filter的迭代，continueReading()会被调用来继续运行filter chain
   * 下一个filter会用read buffer中当前所有可用的数据被调用（它同时也会调用onNewConnection()，如果它
   * 之前没被调用的话）
   */
  virtual void continueReading() PURE;

  /**
   * Pass data directly to subsequent filters in the filter chain. This method is used in
   * advanced cases in which a filter needs full control over how subsequent filters view data,
   * and does not want to make use of connection-level buffering. Using this method allows
   * a filter to buffer data (or not) and then periodically inject data to subsequent filters,
   * indicating end_stream at an appropriate time. This can be used to implement rate limiting,
   * periodic data emission, etc.
   * 将数据直接传递给filter chain中后面的filters，这个方法用在一些高级的场景，一个filter需要完全掌控
   * 后续filters看到的数据并且不想要利用连接级别的缓存，使用这个方法允许一个filter缓存数据并且阶段性地
   * 注入数据到后续的filters
   *
   * When using this callback, filters should generally move passed in buffer and return
   * FilterStatus::StopIteration from their onData() call, since use of this method
   * indicates that a filter does not wish to participate in standard connection-level
   * buffering and continuation and will perform any necessary buffering and continuation on its
   * own.
   *
   * This callback is different from continueReading() in that the specified data and end_stream
   * status will be propagated verbatim to further filters in the filter chain
   * (while continueReading() propagates connection-level read buffer and end_stream status).
   *
   * @param data supplies the read data to be propagated directly to further filters in the filter
   *             chain.
   * @param end_stream supplies the end_stream status to be propagated directly to further filters
   *                   in the filter chain.
   */
  virtual void injectReadDataToFilterChain(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * Return the currently selected upstream host, if any. This can be used for communication
   * between multiple network level filters, for example the TCP proxy filter communicating its
   * selection to another filter for logging.
   * 返回当前选择的upstream host，如果有的话，它可以用于多个network filters之间的交互，例如TCP proxy filter
   * 将它的选择和另一个filter交互用于logging
   */
  virtual Upstream::HostDescriptionConstSharedPtr upstreamHost() PURE;

  /**
   * Set the currently selected upstream host for the connection.
   * 为连接设置当前选择的upstream host
   */
  virtual void upstreamHost(Upstream::HostDescriptionConstSharedPtr host) PURE;
};

/**
 * A read path binary connection filter.
 * 二进制connnection filter的读路径
 */
class ReadFilter {
public:
  virtual ~ReadFilter() = default;

  /**
   * Called when data is read on the connection.
   * 当数据在连接上读取的时候被调用
   * @param data supplies the read data which may be modified.
   * @参数data提供了读取的数据，可能被修改
   * @param end_stream supplies whether this is the last byte on the connection. This will only
   *        be set if the connection has half-close semantics enabled.
   * @参数end_stream表明是否是连接的最后一个字节，这只会在连接使能了half-close语义的时候才会被设置
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onData(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * Called when a connection is first established. Filters should do one time long term processing
   * that needs to be done when a connection is established. Filter chain iteration can be stopped
   * if needed.
   * 当一个连接建立的时候被调用，Filters应该做一次长期处理，在连接建立的是时候需要做
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onNewConnection() PURE;

  /**
   * Initializes the read filter callbacks used to interact with the filter manager. It will be
   * called by the filter manager a single time when the filter is first registered. Thus, any
   * construction that requires the backing connection should take place in the context of this
   * function.
   * 初始化用于和filter manager交互的read filter callbacks，它会被filter manager调用一次，当filter
   * 第一次被注册的时候，因此任何需要backing connection的构造应该在这个函数的上下文中发生
   *
   * IMPORTANT: No outbound networking or complex processing should be done in this function.
   *            That should be done in the context of onNewConnection() if needed.
   * 重要：任何对外的网络连接或者复杂的处理都不应该在这个函数里发生，这些都应该在onNewConnection()，如果
   * 需要的话
   *
   * @param callbacks supplies the callbacks.
   */
  virtual void initializeReadFilterCallbacks(ReadFilterCallbacks& callbacks) PURE;
};

using ReadFilterSharedPtr = std::shared_ptr<ReadFilter>;

/**
 * A combination read and write filter. This allows a single filter instance to cover
 * both the read and write paths.
 */
class Filter : public WriteFilter, public ReadFilter {};
using FilterSharedPtr = std::shared_ptr<Filter>;

/**
 * Interface for adding individual network filters to a manager.
 * 用于添加单个network filters到一个manager中的接口
 */
class FilterManager {
public:
  virtual ~FilterManager() = default;

  /**
   * Add a write filter to the connection. Filters are invoked in LIFO order (the last added
   * filter is called first).
   */
  virtual void addWriteFilter(WriteFilterSharedPtr filter) PURE;

  /**
   * Add a combination filter to the connection. Equivalent to calling both addWriteFilter()
   * and addReadFilter() with the same filter instance.
   */
  virtual void addFilter(FilterSharedPtr filter) PURE;

  /**
   * Add a read filter to the connection. Filters are invoked in FIFO order (the filter added
   * first is called first).
   */
  virtual void addReadFilter(ReadFilterSharedPtr filter) PURE;

  /**
   * Remove a read filter from the connection.
   */
  virtual void removeReadFilter(ReadFilterSharedPtr filter) PURE;

  /**
   * Initialize all of the installed read filters. This effectively calls onNewConnection() on
   * each of them.
   * 初始化所有安装了的read filters，这有效地调用onNewConnection()
   * @return true if read filters were initialized successfully, otherwise false.
   * @返回true，如果read filters已经成功初始化了
   */
  virtual bool initializeReadFilters() PURE;
};

/**
 * This function is used to wrap the creation of a network filter chain for new connections as
 * they come in. Filter factories create the lambda at configuration initialization time, and then
 * they are used at runtime.
 * 这个函数用于在新的连接进来的时候封装一个network filter的创建，Filter factories在配置初始化的时候创建
 * lambda，并且在运行时使用它们
 * @param filter_manager supplies the filter manager for the connection to install filters
 * to. Typically the function will install a single filter, but it's technically possibly to
 * install more than one if desired.
 * @参数filter_manager提供了filter manager用于在连接上安装filters，一般来说这个函数会安装一个filter
 * 但是从技术上来说允许安装多个，如果需要的话
 */
using FilterFactoryCb = std::function<void(FilterManager& filter_manager)>;

/**
 * Callbacks used by individual listener filter instances to communicate with the listener filter
 * manager.
 * 由单个listener filter实例使用，用来和lister filter manager进行交互的callbacks
 */
class ListenerFilterCallbacks {
public:
  virtual ~ListenerFilterCallbacks() = default;

  /**
   * @return ConnectionSocket the socket the filter is operating on.
   */
  virtual ConnectionSocket& socket() PURE;

  /**
   * @return the Dispatcher for issuing events.
   */
  virtual Event::Dispatcher& dispatcher() PURE;

  /**
   * If a filter stopped filter iteration by returning FilterStatus::StopIteration,
   * the filter should call continueFilterChain(true) when complete to continue the filter chain,
   * or continueFilterChain(false) if the filter execution failed and the connection must be
   * closed.
   * @param success boolean telling whether the filter execution was successful or not.
   */
  virtual void continueFilterChain(bool success) PURE;

  /**
   * @param name the namespace used in the metadata in reverse DNS format, for example:
   * envoy.test.my_filter.
   * @param value the struct to set on the namespace. A merge will be performed with new values for
   * the same key overriding existing.
   */
  virtual void setDynamicMetadata(const std::string& name, const ProtobufWkt::Struct& value) PURE;

  /**
   * @return const envoy::config::core::v3::Metadata& the dynamic metadata associated with this
   * connection.
   * @返回和这个连接相关的dynamic metadata
   */
  virtual envoy::config::core::v3::Metadata& dynamicMetadata() PURE;
  virtual const envoy::config::core::v3::Metadata& dynamicMetadata() const PURE;

  /**
   * @return Object on which filters can share data on a per-request basis.
   */
  virtual StreamInfo::FilterState& filterState() PURE;
};

/**
 *  Interface for a listener filter matching with incoming traffic.
 */
class ListenerFilterMatcher {
public:
  virtual ~ListenerFilterMatcher() = default;
  virtual bool matches(Network::ListenerFilterCallbacks& cb) const PURE;
};
using ListenerFilterMatcherPtr = std::unique_ptr<ListenerFilterMatcher>;
using ListenerFilterMatcherSharedPtr = std::shared_ptr<ListenerFilterMatcher>;

/**
 * Listener Filter
 */
class ListenerFilter {
public:
  virtual ~ListenerFilter() = default;

  /**
   * Called when a new connection is accepted, but before a Connection is created.
   * 当一个新的连接被接收的时候调用，但是在一个Connection创建之前
   * Filter chain iteration can be stopped if needed.
   * Filter chain的迭代可以暂停，如果需要的话
   * @param cb the callbacks the filter instance can use to communicate with the filter chain.
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onAccept(ListenerFilterCallbacks& cb) PURE;
};

using ListenerFilterPtr = std::unique_ptr<ListenerFilter>;

/**
 * Interface for filter callbacks and adding listener filters to a manager.
 * filter callbacks的接口并且增加listener filters到一个manager
 */
class ListenerFilterManager {
public:
  virtual ~ListenerFilterManager() = default;

  /**
   * Add a filter to the listener. Filters are invoked in FIFO order (the filter added
   * first is called first).
   * 增加一个filter到listener，Filters按照FIFO的顺序被调用
   * @param listener_filter_matcher supplies the matcher to decide when filter is enabled.
   * @参数listener_filter_matcher提供了matcher用来决定何时使能filter
   * @param filter supplies the filter being added.
   * @参数filter提供了被增加的filter
   */
  virtual void addAcceptFilter(const ListenerFilterMatcherSharedPtr& listener_filter_matcher,
                               ListenerFilterPtr&& filter) PURE;
};

/**
 * This function is used to wrap the creation of a listener filter chain for new sockets as they are
 * created. Filter factories create the lambda at configuration initialization time, and then they
 * are used at runtime.
 * 这个函数用于封装对于一个listener filter chain的创建，对于新的sockets，在它们创建的时候，Filter factories
 * 创建lambda在配置初始化的时候，之后在runtime使用
 * @param filter_manager supplies the filter manager for the listener to install filters to.
 * Typically the function will install a single filter, but it's technically possibly to install
 * more than one if desired.
 * @参数filter_manager提供了filter manager用于listener安装filters，一般来说这个函数会安装单个的filter
 * 但是从技术上来说，可以安装多个，如果需要的话
 */
using ListenerFilterFactoryCb = std::function<void(ListenerFilterManager& filter_manager)>;

/**
 * Interface representing a single filter chain.
 * 代表单个filter chain的接口
 */
class FilterChain {
public:
  virtual ~FilterChain() = default;

  /**
   * @return const TransportSocketFactory& a transport socket factory to be used by the new
   * connection.
   * @返回TransportSocketFactory&，一个能被新的连接使用的transport socket的factory
   */
  virtual const TransportSocketFactory& transportSocketFactory() const PURE;

  /**
   * @return std::chrono::milliseconds the amount of time to wait for the transport socket to report
   * that a connection has been established. If the timeout is reached, the connection is closed. 0
   * specifies a disabled timeout.
   * 如果超时了，连接会被关闭，0表明禁止超时
   */
  virtual std::chrono::milliseconds transportSocketConnectTimeout() const PURE;

  /**
   * const std::vector<FilterFactoryCb>& a list of filters to be used by the new connection.
   * 一系列用于新的连接的filters
   */
  virtual const std::vector<FilterFactoryCb>& networkFilterFactories() const PURE;

  /**
   * @return the name of this filter chain.
   * @返回这个filter chain的名字
   */
  virtual absl::string_view name() const PURE;
};

using FilterChainSharedPtr = std::shared_ptr<FilterChain>;

/**
 * A filter chain that can be drained.
 * 一个可以排干的filter chain
 */
class DrainableFilterChain : public FilterChain {
public:
  // 开始draining
  virtual void startDraining() PURE;
};

using DrainableFilterChainSharedPtr = std::shared_ptr<DrainableFilterChain>;

/**
 * Interface for searching through configured filter chains.
 * 用于遍历配置的filter chains的接口
 */
class FilterChainManager {
public:
  virtual ~FilterChainManager() = default;

  /**
   * Find filter chain that's matching metadata from the new connection.
   * 找到匹配新的连接的metadata的filter chain
   * @param socket supplies connection metadata that's going to be used for the filter chain lookup.
   * @参数socket提供了连接的元数据用于filter chain的查找
   * @return const FilterChain* filter chain to be used by the new connection,
   *         nullptr if no matching filter chain was found.
   */
  virtual const FilterChain* findFilterChain(const ConnectionSocket& socket) const PURE;
};

/**
 * Callbacks used by individual UDP listener read filter instances to communicate with the filter
 * manager.
 * 由单个UDP listener read filter实例调用，用来和filter manager交互的回调函数
 */
class UdpReadFilterCallbacks {
public:
  virtual ~UdpReadFilterCallbacks() = default;

  /**
   * @return the udp listener that owns this read filter.
   * @返回拥有这个read filter的udp listener
   */
  virtual UdpListener& udpListener() PURE;
};

/**
 * UDP Listener Read Filter
 */
class UdpListenerReadFilter {
public:
  virtual ~UdpListenerReadFilter() = default;

  /**
   * Called when a new data packet is received on a UDP listener.
   * @param data supplies the read data which may be modified.
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onData(UdpRecvData& data) PURE;

  /**
   * Called when there is an error event in the receive data path.
   *
   * @param error_code supplies the received error on the listener.
   * @return status used by the filter manager to manage further filter iteration.
   */
  virtual FilterStatus onReceiveError(Api::IoError::IoErrorCode error_code) PURE;

protected:
  /**
   * @param callbacks supplies the read filter callbacks used to interact with the filter manager.
   */
  UdpListenerReadFilter(UdpReadFilterCallbacks& callbacks) : read_callbacks_(&callbacks) {}

  UdpReadFilterCallbacks* read_callbacks_{};
};

using UdpListenerReadFilterPtr = std::unique_ptr<UdpListenerReadFilter>;

/**
 * Interface for adding UDP listener filters to a manager.
 * 接口用于添加UDP listener filters到一个manager
 */
class UdpListenerFilterManager {
public:
  virtual ~UdpListenerFilterManager() = default;

  /**
   * Add a read filter to the udp listener. Filters are invoked in FIFO order (the
   * filter added first is called first).
   * 增加一个read filter到udp listener，Filters按照FIFO的顺序被调用
   * @param filter supplies the filter being added.
   */
  virtual void addReadFilter(UdpListenerReadFilterPtr&& filter) PURE;
};

using UdpListenerFilterFactoryCb = std::function<void(
    UdpListenerFilterManager& udp_listener_filter_manager, UdpReadFilterCallbacks& callbacks)>;

/**
 * Creates a chain of network filters for a new connection.
 * 为一个新的连接创建network filter chains
 */
class FilterChainFactory {
public:
  virtual ~FilterChainFactory() = default;

  /**
   * Called to create the network filter chain.
   * 被调用用于创建network filter chain
   * @param connection supplies the connection to create the chain on.
   * @param filter_factories supplies a list of filter factories to create the chain from.
   * @参数filter_factories提供了一系列的filter factories用于创建chain
   * @return true if filter chain was created successfully. Otherwise
   *   false, e.g. filter chain is empty.
   */
  virtual bool createNetworkFilterChain(Connection& connection,
                                        const std::vector<FilterFactoryCb>& filter_factories) PURE;

  /**
   * Called to create the listener filter chain.
   * 被调用用于创建listener filter chain
   * @param listener supplies the listener to create the chain on.
   * @参数listener提供了用于创建chain的listener
   * @return true if filter chain was created successfully. Otherwise false.
   */
  virtual bool createListenerFilterChain(ListenerFilterManager& listener) PURE;

  /**
   * Called to create a Udp Listener Filter Chain object
   * 被调用用于创建udp listener filter chain
   *
   * @param udp_listener supplies the listener to create the chain on.
   * @参数udp_listener提供了listener用于创建chain
   * @param callbacks supplies the callbacks needed to create a filter.
   * @参数callbacks提供了创建一个filter所需的callbacks
   */
  virtual void createUdpListenerFilterChain(UdpListenerFilterManager& udp_listener,
                                            UdpReadFilterCallbacks& callbacks) PURE;
};

} // namespace Network
} // namespace Envoy
