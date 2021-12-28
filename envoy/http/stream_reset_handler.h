#pragma once

#include "envoy/common/pure.h"

// Stream Reset is refactored from the codec to avoid cyclical dependencies with
// the BufferMemoryAccount interface.
namespace Envoy {
namespace Http {

/**
 * Stream reset reasons.
 */
enum class StreamResetReason {
  // If a local codec level reset was sent on the stream.
  LocalReset,
  // If a local codec level refused stream reset was sent on the stream (allowing for retry).
  // 如果是本地的codec级别的refused stream reset被发送到stream（允许重试）
  LocalRefusedStreamReset,
  // If a remote codec level reset was received on the stream.
  RemoteReset,
  // If a remote codec level refused stream reset was received on the stream (allowing for retry).
  // 如果是一个远端编解码器级别的refulsed stream reset，允许重试
  RemoteRefusedStreamReset,
  // If the stream was locally reset by a connection pool due to an initial connection failure.
  // 如果stream被连接池本地重置了，因为一个初始的连接失败
  ConnectionFailure,
  // If the stream was locally reset due to connection termination.
  // 如果stream被本地重置，因为连接终止
  ConnectionTermination,
  // The stream was reset because of a resource overflow.
  // 因为资源的overflow导致stream被重置
  Overflow,
  // Either there was an early TCP error for a CONNECT request or the peer reset with CONNECT_ERROR
  // 对于CONNECT请求有一个early TCP error或者CONNECT_ERROR，来自对端的重置
  ConnectError,
  // Received payload did not conform to HTTP protocol.
  // 收到不符合HTTP协议的负载
  ProtocolError,
  // If the stream was locally reset by the Overload Manager.
  // 如果stream被Overload Manager本地重置了
  OverloadManager
};

/**
 * Handler to reset an underlying HTTP stream.
 * 用于重置底层的HTTP stream的Handler
 */
class StreamResetHandler {
public:
  virtual ~StreamResetHandler() = default;
  /**
   * Reset the stream. No events will fire beyond this point.
   * 重置stream，在这之后不会有事件触发
   * @param reason supplies the reset reason.
   * @参数reason提供了重置的原因
   */
  virtual void resetStream(StreamResetReason reason) PURE;
};

} // namespace Http
} // namespace Envoy
