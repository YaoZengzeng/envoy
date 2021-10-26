#pragma once

#include <cstdint>

#include "envoy/upstream/upstream.h"

#include "source/common/http/codec_client.h"
#include "source/common/http/conn_pool_base.h"

#ifdef ENVOY_ENABLE_QUIC
#include "source/common/quic/client_connection_factory_impl.h"
#include "source/common/quic/envoy_quic_utils.h"
#include "source/common/quic/quic_transport_socket_factory.h"
#else
#error "http3 conn pool should not be built with QUIC disabled"
#endif

namespace Envoy {
namespace Http {
namespace Http3 {

class ActiveClient : public MultiplexedActiveClientBase {
public:
  ActiveClient(Envoy::Http::HttpConnPoolImplBase& parent,
               Upstream::Host::CreateConnectionData& data);
};

// Http3 subclass of FixedHttpConnPoolImpl which exists to store quic data.
// Http3是FixedHttpConnPoolImpl的子类，它存在用于存储quic数据
class Http3ConnPoolImpl : public FixedHttpConnPoolImpl {
public:
  Http3ConnPoolImpl(Upstream::HostConstSharedPtr host, Upstream::ResourcePriority priority,
                    Event::Dispatcher& dispatcher,
                    const Network::ConnectionSocket::OptionsSharedPtr& options,
                    const Network::TransportSocketOptionsConstSharedPtr& transport_socket_options,
                    Random::RandomGenerator& random_generator,
                                                              // 创建客户端的函数
                    Upstream::ClusterConnectivityState& state, CreateClientFn client_fn,
                    CreateCodecFn codec_fn, std::vector<Http::Protocol> protocol,
                    TimeSource& time_source);

  ~Http3ConnPoolImpl() override;

  // Set relevant fields in quic_config based on the cluster configuration
  // supplied in cluster.
  // 设置quic_config的相关字段，基于cluster中提供的cluster配置
  static void setQuicConfigFromClusterConfig(const Upstream::ClusterInfo& cluster,
                                             quic::QuicConfig& quic_config);

  Quic::PersistentQuicInfoImpl& quicInfo() { return *quic_info_; }

private:
  // Store quic helpers which can be shared between connections and must live
  // beyond the lifetime of individual connections.
  // 存储quic helpers，它能在连接之间共享并且必须超越单个连接的生命周期而存在
  std::unique_ptr<Quic::PersistentQuicInfoImpl> quic_info_;
};

ConnectionPool::InstancePtr
allocateConnPool(Event::Dispatcher& dispatcher, Random::RandomGenerator& random_generator,
                 Upstream::HostConstSharedPtr host, Upstream::ResourcePriority priority,
                 const Network::ConnectionSocket::OptionsSharedPtr& options,
                 const Network::TransportSocketOptionsConstSharedPtr& transport_socket_options,
                 Upstream::ClusterConnectivityState& state, TimeSource& time_source,
                 Quic::QuicStatNames& quic_stat_names, Stats::Scope& scope);

} // namespace Http3
} // namespace Http
} // namespace Envoy
