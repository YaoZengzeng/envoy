#pragma once

#include "envoy/common/scope_tracker.h"
#include "envoy/event/dispatcher.h"

#include "source/common/common/assert.h"

namespace Envoy {

// A small class for managing the scope of a tracked object which is currently having
// work done in this thread.
// 一个小的类用于管理一个tracked object的scope，它已经在这个线程线程上完成了工作
//
// When created, it appends the tracked object to the tracker's stack of tracked objects, and
// when destroyed it pops the tracker's stack of tracked object, which should be the object it
// registered.
// 当创建的时候，它扩展被追踪的对象到tracker的stack of tracked objects
// 当被销毁时，它把之前加入的对象从tracker的stack of tracked object中弹出，
class ScopeTrackerScopeState {
public:
  ScopeTrackerScopeState(const ScopeTrackedObject* object, Event::ScopeTracker& tracker)
      : registered_object_(object), tracker_(tracker) {
    tracker_.pushTrackedObject(registered_object_);
  }

  ~ScopeTrackerScopeState() {
    // If ScopeTrackerScopeState is always used for managing tracked objects,
    // then the object popped off should be the object we registered.
    // 如果ScopeTrackerScopeState总是用于管理tracked objects，那么弹出的对象应该是我们
    // 注册的那个对象
    tracker_.popTrackedObject(registered_object_);
  }

  // Make this object stack-only, it doesn't make sense for it
  // to be on the heap since it's tracking a stack of active operations.
  // 让整个对象只在栈上，让它在堆上并不合理，因为它只追踪当前活跃操作的栈
  void* operator new(std::size_t) = delete;

private:
  const ScopeTrackedObject* registered_object_;
  Event::ScopeTracker& tracker_;
};

} // namespace Envoy
