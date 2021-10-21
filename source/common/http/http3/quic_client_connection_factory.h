#pragma once

namespace Envoy {
namespace Http {

// Store quic helpers which can be shared between connections and must live
// beyond the lifetime of individual connections.
// 存储quic helpers，它可以在连接之间共享并且必须比单个连接的生命周期要长
struct PersistentQuicInfo {
  virtual ~PersistentQuicInfo() = default;
};

} // namespace Http
} // namespace Envoy
