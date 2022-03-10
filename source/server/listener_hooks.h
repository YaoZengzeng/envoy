#pragma once

#include "envoy/common/pure.h"

namespace Envoy {

/**
 * Hooks in the server to allow for integration testing. The real server just uses an empty
 * implementation defined below.
 * server中的Hooks用于运行集成测试，真的server只是使用一个空的实现
 */
class ListenerHooks {
public:
  virtual ~ListenerHooks() = default;

  /**
   * Called when a worker has added a listener and it is listening.
   */
  virtual void onWorkerListenerAdded() PURE;

  /**
   * Called when a worker has removed a listener and it is no longer listening.
   */
  virtual void onWorkerListenerRemoved() PURE;

  /**
   * Called when all workers have started.
   * 当所有workers已经启动时被调用
   */
  virtual void onWorkersStarted() PURE;
};

/**
 * Empty implementation of ListenerHooks.
 */
class DefaultListenerHooks : public ListenerHooks {
public:
  // ListenerHooks
  void onWorkerListenerAdded() override {}
  void onWorkerListenerRemoved() override {}
  void onWorkersStarted() override {}
};

} // namespace Envoy
