#pragma once

namespace Envoy {
namespace Network {

/**
 * Action that should occur on a connection after I/O.
 * 在I/O之后应该发生在一个连接之上的事件
 */
enum class PostIoAction {
  // Close the connection.
  Close,
  // Keep the connection open.
  KeepOpen
};

} // namespace Network
} // namespace Envoy
