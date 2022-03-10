#pragma once

#include "envoy/network/listener.h"

#include "source/common/event/dispatcher_impl.h"
#include "source/common/network/listen_socket_impl.h"

namespace Envoy {
namespace Network {

/**
 * Base libevent implementation of Network::Listener.
 */
class BaseListenerImpl : public virtual Listener {
public:
  /**
   * @param socket the listening socket for this listener. It might be shared
   * with other listeners if all listeners use single listen socket.
   * @参数socket是这个listener的监听端口，它可能和其他的listeners共享，如果所有的listeners使用单个的listener socket
   */
  BaseListenerImpl(Event::DispatcherImpl& dispatcher, SocketSharedPtr socket);

protected:
  Address::InstanceConstSharedPtr local_address_;
  Event::DispatcherImpl& dispatcher_;
  const SocketSharedPtr socket_;
};

} // namespace Network
} // namespace Envoy
