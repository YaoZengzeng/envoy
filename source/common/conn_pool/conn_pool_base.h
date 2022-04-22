#pragma once

#include "envoy/common/conn_pool.h"
#include "envoy/event/dispatcher.h"
#include "envoy/network/connection.h"
#include "envoy/stats/timespan.h"
#include "envoy/upstream/cluster_manager.h"

#include "source/common/common/dump_state_utils.h"
#include "source/common/common/linked_object.h"

#include "absl/strings/string_view.h"

namespace Envoy {
namespace ConnectionPool {

class ConnPoolImplBase;

// A placeholder struct for whatever data a given connection pool needs to
// successfully attach and upstream connection to a downstream connection.
// 一个placeholder结构，用于存放任何连接池需要成功attach并且关联upstream连接到downstream连接
// 需要的结构
struct AttachContext {
  // Add a virtual destructor to allow for the dynamic_cast ASSERT in typedContext.
  virtual ~AttachContext() = default;
};

// ActiveClient provides a base class for connection pool clients that handles connection timings
// as well as managing the connection timeout.
// ActiveClient提供了一个基类用于连接池客户端，处理连接connection timings以及管理连接超时
class ActiveClient : public LinkedObject<ActiveClient>,
                     public Network::ConnectionCallbacks,
                     public Event::DeferredDeletable,
                     protected Logger::Loggable<Logger::Id::pool> {
public:
  ActiveClient(ConnPoolImplBase& parent, uint32_t lifetime_stream_limit,
               uint32_t concurrent_stream_limit);
  ~ActiveClient() override;

  virtual void releaseResources() { releaseResourcesBase(); }
  void releaseResourcesBase();

  // Network::ConnectionCallbacks
  void onAboveWriteBufferHighWatermark() override {}
  void onBelowWriteBufferLowWatermark() override {}

  // Called if the connection does not complete within the cluster's connectTimeout()
  // 当连接没有在cluster的connectTimeout()内完成时被调用
  void onConnectTimeout();

  // Called if the maximum connection duration is reached.
  void onConnectionDurationTimeout();

  // Returns the concurrent stream limit, accounting for if the total stream limit
  // is less than the concurrent stream limit.
  virtual uint32_t effectiveConcurrentStreamLimit() const {
    return std::min(remaining_streams_, concurrent_stream_limit_);
  }

  // Returns the application protocol, or absl::nullopt for TCP.
  virtual absl::optional<Http::Protocol> protocol() const PURE;

  virtual int64_t currentUnusedCapacity() const {
    int64_t remaining_concurrent_streams =
        static_cast<int64_t>(concurrent_stream_limit_) - numActiveStreams();

    return std::min<int64_t>(remaining_streams_, remaining_concurrent_streams);
  }

  // Closes the underlying connection.
  // 关闭底层的连接
  virtual void close() PURE;
  // Returns the ID of the underlying connection.
  virtual uint64_t id() const PURE;
  // Returns true if this closed with an incomplete stream, for stats tracking/ purposes.
  virtual bool closingWithIncompleteStream() const PURE;
  // Returns the number of active streams on this connection.
  // 返回连接上的active streams的数目
  virtual uint32_t numActiveStreams() const PURE;

  // This function is called onStreamClosed to see if there was a negative delta
  // and (if necessary) update associated bookkeeping.
  // 这个函数在onStreamClosed被调用来看是否有negative delta，并且如果必要的话，更新相关的bookkeeping
  // HTTP/1 and TCP pools can not have negative delta so the default implementation simply returns
  // false. The HTTP/2 connection pool can have this state, so overrides this function.
  // HTTP/1和TCP连接池不会有negative delta，因此默认的实现简单地返回false，HTTP/2的连接池会有这个状态
  // 因此，覆盖这个函数
  virtual bool hadNegativeDeltaOnStreamClosed() { return false; }

  enum class State {
    CONNECTING, // Connection is not yet established.
    READY,      // Additional streams may be immediately dispatched to this connection.
    BUSY,       // Connection is at its concurrent stream limit.
    DRAINING,   // No more streams can be dispatched to this connection, and it will be closed
    // when all streams complete.
    CLOSED // Connection is closed and object is queued for destruction.
  };

  State state() const { return state_; }

  void setState(State state) {
    // If the client is transitioning to draining, update the remaining
    // streams and pool and cluster capacity.
    if (state == State::DRAINING) {
      drain();
    }
    state_ = state;
  }

  // Sets the remaining streams to 0, and updates pool and cluster capacity.
  virtual void drain();

  // parent_包含连接池的信息
  ConnPoolImplBase& parent_;
  // The count of remaining streams allowed for this connection.
  // This will start out as the total number of streams per connection if capped
  // by configuration, or it will be set to std::numeric_limits<uint32_t>::max() to be
  // (functionally) unlimited.
  // TODO: this could be moved to an optional to make it actually unlimited.
  // 配置的一些连接信息
  uint32_t remaining_streams_;
  uint32_t configured_stream_limit_;
  uint32_t concurrent_stream_limit_;
  Upstream::HostDescriptionConstSharedPtr real_host_description_;
  Stats::TimespanPtr conn_connect_ms_;
  Stats::TimespanPtr conn_length_;
  Event::TimerPtr connect_timer_;
  Event::TimerPtr connection_duration_timer_;
  bool resources_released_{false};
  bool timed_out_{false};

private:
  // client的状态
  State state_{State::CONNECTING};
};

// PendingStream is the base class tracking streams for which a connection has been created but not
// yet established.
// PendingStream是一个基类用于追踪streams，当一个连接已经创建但是还没有建立
class PendingStream : public LinkedObject<PendingStream>, public ConnectionPool::Cancellable {
public:
  PendingStream(ConnPoolImplBase& parent);
  ~PendingStream() override;

  // ConnectionPool::Cancellable
  // 提供了一个cancel函数
  void cancel(Envoy::ConnectionPool::CancelPolicy policy) override;

  // The context here returns a pointer to whatever context is provided with newStream(),
  // which will be passed back to the parent in onPoolReady or onPoolFailure.
  // 这里的context返回在调用newStream()时提供的context的指针
  // 它会传递给在parent中的onPoolReady或者onPoolFailure
  virtual AttachContext& context() PURE;

  // 包含了ConnPoolImplBase作为parent
  ConnPoolImplBase& parent_;
};

using PendingStreamPtr = std::unique_ptr<PendingStream>;

using ActiveClientPtr = std::unique_ptr<ActiveClient>;

// Base class that handles stream queueing logic shared between connection pool implementations.
// 用于在不同连接池实现共享的处理stream排队逻辑的基类
class ConnPoolImplBase : protected Logger::Loggable<Logger::Id::pool> {
public:
  ConnPoolImplBase(Upstream::HostConstSharedPtr host, Upstream::ResourcePriority priority,
                   Event::Dispatcher& dispatcher,
                   const Network::ConnectionSocket::OptionsSharedPtr& options,
                   const Network::TransportSocketOptionsConstSharedPtr& transport_socket_options,
                   Upstream::ClusterConnectivityState& state);
  virtual ~ConnPoolImplBase();

  void deleteIsPendingImpl();
  // By default, the connection pool will track connected and connecting stream
  // capacity as streams are created and destroyed. QUIC does custom stream
  // accounting so will override this to false.
  // 默认情况下，连接池会追踪connected以及connecting的stream capacity，在streams被创建以及销毁的时候
  // QUIC做自定义的stream accouting，这样会覆盖为false
  virtual bool trackStreamCapacity() { return true; }

  // A helper function to get the specific context type from the base class context.
  // 一个helper函数从基类的context里获取特定的context类型
  template <class T> T& typedContext(AttachContext& context) {
    ASSERT(dynamic_cast<T*>(&context) != nullptr);
    return *static_cast<T*>(&context);
  }

  // Determines if prefetching is warranted based on the number of streams in
  // use, pending streams, anticipated and/or currently unused capacity, and
  // preconnect configuration.
  //
  // If anticipate_incoming_stream is true this assumes a call to newStream is
  // pending, which is true for global preconnect.
  static bool shouldConnect(size_t pending_streams, size_t active_streams,
                            int64_t connecting_and_connected_capacity, float preconnect_ratio,
                            bool anticipate_incoming_stream = false);

  // Envoy::ConnectionPool::Instance implementation helpers
  void addIdleCallbackImpl(Instance::IdleCb cb);
  // Returns true if the pool is idle.
  bool isIdleImpl() const;
  void drainConnectionsImpl(DrainBehavior drain_behavior);
  const Upstream::HostConstSharedPtr& host() const { return host_; }
  // Called if this pool is likely to be picked soon, to determine if it's worth preconnecting.
  // 在连接池可能马上被选择的时候调用，来决定是否值得preconnecting
  bool maybePreconnectImpl(float global_preconnect_ratio);

  // Closes and destroys all connections. This must be called in the destructor of
  // derived classes because the derived ActiveClient will downcast parent_ to a more
  // specific type of ConnPoolImplBase, but if the more specific part is already destructed
  // (due to bottom-up destructor ordering in c++) that access will be invalid.
  void destructAllConnections();

  // Returns a new instance of ActiveClient.
  // 返回一个ActiveClient的一个新实例，纯虚函数，交由HTTP或者TCP连接池实现
  virtual ActiveClientPtr instantiateActiveClient() PURE;

  // Gets a pointer to the list that currently owns this client.
  std::list<ActiveClientPtr>& owningList(ActiveClient::State state);

  // Removes the PendingStream from the list of streams. Called when the PendingStream is
  // cancelled, e.g. when the stream is reset before a connection has been established.
  // 从一系列的streams中移除PendingStream，在PendingStream被取消的时候调用
  // 例如，当stream被重置，在一个连接建立好之前
  void onPendingStreamCancel(PendingStream& stream, Envoy::ConnectionPool::CancelPolicy policy);

  // Fails all pending streams, calling onPoolFailure on the associated callbacks.
  void purgePendingStreams(const Upstream::HostDescriptionConstSharedPtr& host_description,
                           absl::string_view failure_reason,
                           ConnectionPool::PoolFailureReason pool_failure_reason);

  // Closes any idle connections as this pool is drained.
  // 关闭所有的idle connections，因为连接池正在被排干
  void closeIdleConnectionsForDrainingPool();

  // Changes the state_ of an ActiveClient and moves to the appropriate list.
  // 改变一个ActiveClient的state_并且将它移动到对应的list
  void transitionActiveClientState(ActiveClient& client, ActiveClient::State new_state);

  void onConnectionEvent(ActiveClient& client, absl::string_view failure_reason,
                         Network::ConnectionEvent event);

  // See if the pool has gone idle. If we're draining, this will also close idle connections.
  // 看看连接池是否变为空闲，如果我们正在draining，这会选择关闭idle connections
  void checkForIdleAndCloseIdleConnsIfDraining();

  void scheduleOnUpstreamReady();
  // 构建一个新的StreamImpl
  ConnectionPool::Cancellable* newStreamImpl(AttachContext& context);

  // 纯虚函数，交由HTTP或者TCP连接池实现
  virtual ConnectionPool::Cancellable* newPendingStream(AttachContext& context) PURE;

  virtual void attachStreamToClient(Envoy::ConnectionPool::ActiveClient& client,
                                    AttachContext& context);

  virtual void onPoolFailure(const Upstream::HostDescriptionConstSharedPtr& host_description,
                             absl::string_view failure_reason,
                             ConnectionPool::PoolFailureReason pool_failure_reason,
                             AttachContext& context) PURE;
  virtual void onPoolReady(ActiveClient& client, AttachContext& context) PURE;
  // Called by derived classes any time a stream is completed or destroyed for any reason.
  void onStreamClosed(Envoy::ConnectionPool::ActiveClient& client, bool delay_attaching_stream);

  Event::Dispatcher& dispatcher() { return dispatcher_; }
  Upstream::ResourcePriority priority() const { return priority_; }
  const Network::ConnectionSocket::OptionsSharedPtr& socketOptions() { return socket_options_; }
  const Network::TransportSocketOptionsConstSharedPtr& transportSocketOptions() {
    return transport_socket_options_;
  }
  bool hasPendingStreams() const { return !pending_streams_.empty(); }

  void decrClusterStreamCapacity(uint32_t delta) {
    state_.decrConnectingAndConnectedStreamCapacity(delta);
  }
  void incrClusterStreamCapacity(uint32_t delta) {
    state_.incrConnectingAndConnectedStreamCapacity(delta);
  }
  void dumpState(std::ostream& os, int indent_level = 0) const {
    const char* spaces = spacesForLevel(indent_level);
    os << spaces << "ConnPoolImplBase " << this << DUMP_MEMBER(ready_clients_.size())
       << DUMP_MEMBER(busy_clients_.size()) << DUMP_MEMBER(connecting_clients_.size())
       << DUMP_MEMBER(connecting_stream_capacity_) << DUMP_MEMBER(num_active_streams_)
       << DUMP_MEMBER(pending_streams_.size())
       << " per upstream preconnect ratio: " << perUpstreamPreconnectRatio();
  }

  friend std::ostream& operator<<(std::ostream& os, const ConnPoolImplBase& s) {
    s.dumpState(os);
    return os;
  }
  Upstream::ClusterConnectivityState& state() { return state_; }

  void decrConnectingAndConnectedStreamCapacity(uint32_t delta) {
    state_.decrConnectingAndConnectedStreamCapacity(delta);
    ASSERT(connecting_stream_capacity_ >= delta);
    connecting_stream_capacity_ -= delta;
  }

  void incrConnectingAndConnectedStreamCapacity(uint32_t delta) {
    state_.incrConnectingAndConnectedStreamCapacity(delta);
    connecting_stream_capacity_ += delta;
  }

  // Called when an upstream is ready to serve pending streams.
  // 当一个upstream准备好服务pending streams的时候使用
  void onUpstreamReady();

protected:
  // 默认情况下onConnected()什么都不做，只有HTTP的连接池会做处理
  virtual void onConnected(Envoy::ConnectionPool::ActiveClient&) {}

  enum class ConnectionResult {
    FailedToCreateConnection,
    CreatedNewConnection,
    ShouldNotConnect,
    NoConnectionRateLimited,
    CreatedButRateLimited,
  };
  // Creates up to 3 connections, based on the preconnect ratio.
  // Returns the ConnectionResult of the last attempt.
  // 创建三个连接，基于preconnect ratio，返回最后一次尝试的ConnectionResult
  ConnectionResult tryCreateNewConnections();

  // Creates a new connection if there is sufficient demand, it is allowed by resourceManager, or
  // to avoid starving this pool.
  // 创建一个新的连接，如果有充足的需求，它需要被resourceManager允许，避免使这个连接池饥饿
  // Demand is determined either by perUpstreamPreconnectRatio() or global_preconnect_ratio
  // if this is called by maybePreconnect()
  // 需要要么由perUpstreamPreconnectRatio()，或者由global_preconnect_ratio决定
  // 如果这个函数被maybePreconnect()调用
  ConnectionResult tryCreateNewConnection(float global_preconnect_ratio = 0);

  // A helper function which determines if a canceled pending connection should
  // be closed as excess or not.
  bool connectingConnectionIsExcess() const;

  // A helper function which determines if a new incoming stream should trigger
  // connection preconnect.
  // 一个helper函数，决定是否一个新的incoming stream应该触发connection preconnect
  bool shouldCreateNewConnection(float global_preconnect_ratio) const;

  float perUpstreamPreconnectRatio() const;

  ConnectionPool::Cancellable*
  addPendingStream(Envoy::ConnectionPool::PendingStreamPtr&& pending_stream) {
    // 加入tcp pending streams中，其实是一个抽象接口，供tcp和http连接池共用
    LinkedList::moveIntoList(std::move(pending_stream), pending_streams_);
    state_.incrPendingStreams(1);
    return pending_streams_.front().get();
  }

  bool hasActiveStreams() const { return num_active_streams_ > 0; }

  Upstream::ClusterConnectivityState& state_;

  const Upstream::HostConstSharedPtr host_;
  const Upstream::ResourcePriority priority_;

  Event::Dispatcher& dispatcher_;
  // 连接池要创建的连接的socket options，transport socket options
  const Network::ConnectionSocket::OptionsSharedPtr socket_options_;
  const Network::TransportSocketOptionsConstSharedPtr transport_socket_options_;

  // True if the max requests circuit breakers apply.
  // This will be false for the TCP pool, true otherwise.
  virtual bool enforceMaxRequests() const { return true; }

  std::list<Instance::IdleCb> idle_callbacks_;

  // When calling purgePendingStreams, this list will be used to hold the streams we are about
  // to purge. We need this if one cancelled streams cancels a different pending stream
  std::list<PendingStreamPtr> pending_streams_to_purge_;

  // Clients that are ready to handle additional streams.
  // All entries are in state READY.
  // 所有准备好处理额外streams的Clients
  std::list<ActiveClientPtr> ready_clients_;

  // Clients that are not ready to handle additional streams due to being BUSY or DRAINING.
  std::list<ActiveClientPtr> busy_clients_;

  // Clients that are not ready to handle additional streams because they are CONNECTING.
  std::list<ActiveClientPtr> connecting_clients_;

  // The number of streams that can be immediately dispatched
  // if all CONNECTING connections become connected.
  uint32_t connecting_stream_capacity_{0};

private:
  std::list<PendingStreamPtr> pending_streams_;

  // The number of streams currently attached to clients.
  // 关联到clients的streams的数目
  uint32_t num_active_streams_{0};

  // Whether the connection pool is currently in the process of closing
  // all connections so that it can be gracefully deleted.
  bool is_draining_for_deletion_{false};

  // True iff this object is in the deferred delete list.
  bool deferred_deleting_{false};

  Event::SchedulableCallbackPtr upstream_ready_cb_;
};

} // namespace ConnectionPool
} // namespace Envoy
