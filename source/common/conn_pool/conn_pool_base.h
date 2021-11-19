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
// 一个占位符结构用于不论何种数据结构，一个给定的连接池需要连接一个upstream connection
// 到downstream connection的结构
struct AttachContext {
  // Add a virtual destructor to allow for the dynamic_cast ASSERT in typedContext.
  virtual ~AttachContext() = default;
};

// ActiveClient provides a base class for connection pool clients that handles connection timings
// as well as managing the connection timeout.
// ActiveClient提供了一个基类用于连接池的clients处理连接时序以及管理连接超时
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
  // 当连接没有在cluster的connectTimeout()之内完成时被调用
  void onConnectTimeout();

  // Called if the maximum connection duration is reached.
  // 当达到了maximum connection duration的时候被调用
  void onConnectionDurationTimeout();

  // Returns the concurrent stream limit, accounting for if the total stream limit
  // is less than the concurrent stream limit.
  // 返回当前的stream limit，
  uint32_t effectiveConcurrentStreamLimit() const {
    return std::min(remaining_streams_, concurrent_stream_limit_);
  }

  // Returns the application protocol, or absl::nullopt for TCP.
  virtual absl::optional<Http::Protocol> protocol() const PURE;

  int64_t currentUnusedCapacity() const {
    // 返回的值可能是一个负数？
    int64_t remaining_concurrent_streams =
        static_cast<int64_t>(concurrent_stream_limit_) - numActiveStreams();

    return std::min<int64_t>(remaining_streams_, remaining_concurrent_streams);
  }

  // Closes the underlying connection.
  virtual void close() PURE;
  // Returns the ID of the underlying connection.
  virtual uint64_t id() const PURE;
  // Returns true if this closed with an incomplete stream, for stats tracking/ purposes.
  // 返回true，如果它关闭了并且有一个incomplete stream，用于数据追踪的目的
  virtual bool closingWithIncompleteStream() const PURE;
  // Returns the number of active streams on this connection.
  // 返回这个连接上处于active的streams的数目
  virtual uint32_t numActiveStreams() const PURE;

  // This function is called onStreamClosed to see if there was a negative delta
  // and (if necessary) update associated bookkeeping.
  // 这个函数在onStreamClosed的时候被调用，用来观察是否有negative delta，如果有必要的话，更新相关的bookkeeping
  // HTTP/1 and TCP pools can not have negative delta so the default implementation simply returns
  // false. The HTTP/2 connection pool can have this state, so overrides this function.
  // 对于HTTP/1和TCP连接池不可能有negative delta，因此默认的实现是简单地返回false
  // HTTP/2连接池会有这个状态，因此会覆盖这个函数
  virtual bool hadNegativeDeltaOnStreamClosed() { return false; }

  enum class State {
    // 连接还未建立
    CONNECTING, // Connection is not yet established.
    // 额外的stream能够立即被分发到这个连接
    READY,      // Additional streams may be immediately dispatched to this connection.
    // 连接已经到达了concurrent stream limit
    BUSY,       // Connection is at its concurrent stream limit.
    DRAINING,   // No more streams can be dispatched to this connection, and it will be closed
    // when all streams complete.
    // 连接被关闭了并且对象排队用于析构
    CLOSED // Connection is closed and object is queued for destruction.
  };

  State state() const { return state_; }

  void setState(State state) {
    // If the client is transitioning to draining, update the remaining
    // streams and pool and cluster capacity.
    // 如果client转变为draining，更新remaining streams以及pool和cluster的capacity
    if (state == State::DRAINING) {
      drain();
    }
    state_ = state;
  }

  // Sets the remaining streams to 0, and updates pool and cluster capacity.
  // 设置remaining streams为0，并且更新pool和cluster的capacity
  virtual void drain();

  ConnPoolImplBase& parent_;
  uint32_t remaining_streams_;
  // 当前stream的limit，属性是public，即都可以访问
  uint32_t concurrent_stream_limit_;
  Upstream::HostDescriptionConstSharedPtr real_host_description_;
  Stats::TimespanPtr conn_connect_ms_;
  Stats::TimespanPtr conn_length_;
  Event::TimerPtr connect_timer_;
  Event::TimerPtr connection_duration_timer_;
  bool resources_released_{false};
  bool timed_out_{false};

private:
  State state_{State::CONNECTING};
};

// PendingStream is the base class tracking streams for which a connection has been created but not
// yet established.
// PendingStream是一个基类追踪那些连接已经创建但是还没有established的连接
class PendingStream : public LinkedObject<PendingStream>, public ConnectionPool::Cancellable {
public:
  PendingStream(ConnPoolImplBase& parent);
  ~PendingStream() override;

  // ConnectionPool::Cancellable
  void cancel(Envoy::ConnectionPool::CancelPolicy policy) override;

  // The context here returns a pointer to whatever context is provided with newStream(),
  // which will be passed back to the parent in onPoolReady or onPoolFailure.
  // 这里的context返回一个指向任何context的指针，最初由newStream()提供
  // 它会在onPoolReady和onPoolFailure的时候传回给parent
  virtual AttachContext& context() PURE;

  ConnPoolImplBase& parent_;
};

using PendingStreamPtr = std::unique_ptr<PendingStream>;

using ActiveClientPtr = std::unique_ptr<ActiveClient>;

// Base class that handles stream queueing logic shared between connection pool implementations.
// 基类用于处理stream queueing logic，用于在连接池实现之间共享
class ConnPoolImplBase : protected Logger::Loggable<Logger::Id::pool> {
public:
  ConnPoolImplBase(Upstream::HostConstSharedPtr host, Upstream::ResourcePriority priority,
                   Event::Dispatcher& dispatcher,
                   const Network::ConnectionSocket::OptionsSharedPtr& options,
                   const Network::TransportSocketOptionsConstSharedPtr& transport_socket_options,
                   Upstream::ClusterConnectivityState& state);
  virtual ~ConnPoolImplBase();

  void deleteIsPendingImpl();

  // A helper function to get the specific context type from the base class context.
  template <class T> T& typedContext(AttachContext& context) {
    ASSERT(dynamic_cast<T*>(&context) != nullptr);
    return *static_cast<T*>(&context);
  }

  // Determines if prefetching is warranted based on the number of streams in
  // use, pending streams, anticipated and/or currently unused capacity, and
  // preconnect configuration.
  // 决定是否预取，基于streams的数目，pending streams，预期的或者未使用的capacity
  // 以及preconnect配置
  //
  // If anticipate_incoming_stream is true this assumes a call to newStream is
  // pending, which is true for global preconnect.
  // 如果anticipate_incoming_stream为true，则这假设对于newStream的调用正在pending
  // 对于全局的preconnect为true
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
  // 调用如果一个pool可能很快被选择，用来决定是否值得preconnecting
  bool maybePreconnectImpl(float global_preconnect_ratio);

  // Closes and destroys all connections. This must be called in the destructor of
  // derived classes because the derived ActiveClient will downcast parent_ to a more
  // specific type of ConnPoolImplBase, but if the more specific part is already destructed
  // (due to bottom-up destructor ordering in c++) that access will be invalid.
  // 关闭并且摧毁所有的连接，这必须在继承类的析构函数中调用，因为继承的ActiveClient会将parent_转换为
  // 一个更特定的ConnPoolImplBase的类型，但是如果一个更特定类型的部分已经被析构了（因为c++中自下往上析构的特性）
  // 这样的访问将是非法的
  void destructAllConnections();

  // Returns a new instance of ActiveClient.
  virtual ActiveClientPtr instantiateActiveClient() PURE;

  // Gets a pointer to the list that currently owns this client.
  std::list<ActiveClientPtr>& owningList(ActiveClient::State state);

  // Removes the PendingStream from the list of streams. Called when the PendingStream is
  // cancelled, e.g. when the stream is reset before a connection has been established.
  // 从streams的列表中移除PendingStream，在PendingStream被取消的时候调用，当stream在连接建立完成之前
  // 重置的时候被调用
  void onPendingStreamCancel(PendingStream& stream, Envoy::ConnectionPool::CancelPolicy policy);

  // Fails all pending streams, calling onPoolFailure on the associated callbacks.
  void purgePendingStreams(const Upstream::HostDescriptionConstSharedPtr& host_description,
                           absl::string_view failure_reason,
                           ConnectionPool::PoolFailureReason pool_failure_reason);

  // Closes any idle connections as this pool is drained.
  void closeIdleConnectionsForDrainingPool();

  // Changes the state_ of an ActiveClient and moves to the appropriate list.
  // 改变一个ActiveClient的state_并且将它移动到合适的list
  void transitionActiveClientState(ActiveClient& client, ActiveClient::State new_state);

  void onConnectionEvent(ActiveClient& client, absl::string_view failure_reason,
                         Network::ConnectionEvent event);

  // See if the pool has gone idle. If we're draining, this will also close idle connections.
  // 查看是否pool已经变为idle，如果我们正在draining，这也会同时关闭idle connections
  void checkForIdleAndCloseIdleConnsIfDraining();

  void scheduleOnUpstreamReady();
  ConnectionPool::Cancellable* newStreamImpl(AttachContext& context);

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

protected:
  // 默认的onConnected什么都不做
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
  // 创建至多3个连接，基于preconnect ratio，返回上一次尝试的ConnectionResult
  ConnectionResult tryCreateNewConnections();

  // Creates a new connection if there is sufficient demand, it is allowed by resourceManager, or
  // to avoid starving this pool.
  // 创建一个新的连接，如果有足够的需求，它需要被resourceManager允许，不能让连接池starving
  // Demand is determined either by perUpstreamPreconnectRatio() or global_preconnect_ratio
  // if this is called by maybePreconnect()
  ConnectionResult tryCreateNewConnection(float global_preconnect_ratio = 0);

  // A helper function which determines if a canceled pending connection should
  // be closed as excess or not.
  // 一个帮助函数用来决定一个canceled pending connection是否因为作为超额部分被关闭
  bool connectingConnectionIsExcess() const;

  // A helper function which determines if a new incoming stream should trigger
  // connection preconnect.
  bool shouldCreateNewConnection(float global_preconnect_ratio) const;

  float perUpstreamPreconnectRatio() const;

  ConnectionPool::Cancellable*
  addPendingStream(Envoy::ConnectionPool::PendingStreamPtr&& pending_stream) {
    // 将pending stream放入队列中
    LinkedList::moveIntoList(std::move(pending_stream), pending_streams_);
    state_.incrPendingStreams(1);
    return pending_streams_.front().get();
  }

  bool hasActiveStreams() const { return num_active_streams_ > 0; }

  void incrConnectingAndConnectedStreamCapacity(uint32_t delta) {
    state_.incrConnectingAndConnectedStreamCapacity(delta);
    connecting_stream_capacity_ += delta;
  }

  Upstream::ClusterConnectivityState& state_;

  const Upstream::HostConstSharedPtr host_;
  const Upstream::ResourcePriority priority_;

  Event::Dispatcher& dispatcher_;
  const Network::ConnectionSocket::OptionsSharedPtr socket_options_;
  const Network::TransportSocketOptionsConstSharedPtr transport_socket_options_;

  std::list<Instance::IdleCb> idle_callbacks_;

  // When calling purgePendingStreams, this list will be used to hold the streams we are about
  // to purge. We need this if one cancelled streams cancels a different pending stream
  std::list<PendingStreamPtr> pending_streams_to_purge_;

  // Clients that are ready to handle additional streams.
  // All entries are in state READY.
  std::list<ActiveClientPtr> ready_clients_;

  // Clients that are not ready to handle additional streams due to being BUSY or DRAINING.
  // 那些没有准备好处理额外streams的Clients，因为它处于BUSY或者DRAINING
  std::list<ActiveClientPtr> busy_clients_;

  // Clients that are not ready to handle additional streams because they are CONNECTING.
  // Clients还未准备好处理额外的streams，因为他们正在CONNECTING
  std::list<ActiveClientPtr> connecting_clients_;

  // The number of streams that can be immediately dispatched
  // if all CONNECTING connections become connected.
  // 那些可以立即用于分发的streams的数据，如果所有CONNECTING连接能变为connected的话
  uint32_t connecting_stream_capacity_{0};

private:
  std::list<PendingStreamPtr> pending_streams_;

  // The number of streams currently attached to clients.
  uint32_t num_active_streams_{0};

  // Whether the connection pool is currently in the process of closing
  // all connections so that it can be gracefully deleted.
  bool is_draining_for_deletion_{false};

  // True iff this object is in the deferred delete list.
  bool deferred_deleting_{false};

  void onUpstreamReady();
  Event::SchedulableCallbackPtr upstream_ready_cb_;
};

} // namespace ConnectionPool
} // namespace Envoy
