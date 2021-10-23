#pragma once

#include <memory>

namespace Envoy {
namespace Event {

/**
 * If an object derives from this class, it can be passed to the dispatcher who guarantees to delete
 * it in a future event loop cycle. This allows clear ownership with unique_ptr while not having
 * to worry about stack unwind issues during event processing.
 * 如果一个对象继承自这个类，它能被传递给dispatcher，它能保证在未来的event loop cycle中删除它
 * 这允许对unique_ptr的ownership进行清理，同时不用担心在处理事件的时候有stack unwind issues
 */
class DeferredDeletable {
public:
  virtual ~DeferredDeletable() = default;

  /**
   * Called when an object is passed to `deferredDelete`. This signals that the object will soon
   * be deleted.
   * 当一个对象被传递给`deferredDelete`的时候被调用，这表示这个对象很快会被删除
   */
  virtual void deleteIsPending() {}
};

using DeferredDeletablePtr = std::unique_ptr<DeferredDeletable>;

} // namespace Event
} // namespace Envoy
