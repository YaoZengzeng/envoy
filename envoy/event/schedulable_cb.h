#pragma once

#include <functional>
#include <memory>

#include "envoy/common/pure.h"

namespace Envoy {
namespace Event {

/**
 * Callback wrapper that allows direct scheduling of callbacks in the event loop.
 * Callback wrapper，运行在event loop直接调度callbacks
 */
class SchedulableCallback {
public:
  virtual ~SchedulableCallback() = default;

  /**
   * Schedule the callback so it runs in the current iteration of the event loop after all events
   * scheduled in the current event loop have had a chance to execute.
   * 调度callback，因此它在event loop的当前迭代运行，在所有调度到当前的event loop的events有机会运行之后
   */
  virtual void scheduleCallbackCurrentIteration() PURE;

  /**
   * Schedule the callback so it runs in the next iteration of the event loop. There are no
   * ordering guarantees for callbacks scheduled for the next iteration, not even among
   * next-iteration callbacks.
   * 调度callback，这样它在event loop的下一次迭代中运行，下一次调度的的callbacks没有顺序保证
   * 即使在next-iteration callbacks中
   */
  virtual void scheduleCallbackNextIteration() PURE;

  /**
   * Cancel pending execution of the callback.
   * 取消callback的pending execution
   */
  virtual void cancel() PURE;

  /**
   * Return true whether the SchedulableCallback is scheduled for execution.
   * 返回SchedulableCallback是否允许被调度执行
   */
  virtual bool enabled() PURE;
};

using SchedulableCallbackPtr = std::unique_ptr<SchedulableCallback>;

/**
 * SchedulableCallback factory.
 */
class CallbackScheduler {
public:
  virtual ~CallbackScheduler() = default;

  /**
   * Create a schedulable callback.
   * 创建一个可调度的回调函数
   */
  virtual SchedulableCallbackPtr createSchedulableCallback(const std::function<void()>& cb) PURE;
};

} // namespace Event
} // namespace Envoy
