#pragma once

#include "envoy/common/scope_tracker.h"
#include "envoy/event/dispatcher.h"

#include "source/common/common/assert.h"

namespace Envoy {

// A small class for managing the scope of a tracked object which is currently having
// work done in this thread.
// 一个small class用于管理一个tracked object的范围，这个对象正在此线程中完成工作
//
// When created, it appends the tracked object to the tracker's stack of tracked objects, and
// when destroyed it pops the tracker's stack of tracked object, which should be the object it
// registered.
// 当创建时，它会扩展tracker的栈的tracked object，当它被销毁时，它会从tracker的栈中弹出
class ScopeTrackerScopeState {
public:
  ScopeTrackerScopeState(const ScopeTrackedObject* object, Event::ScopeTracker& tracker)
        // 保存包括注册的对象以及tracker
      : registered_object_(object), tracker_(tracker) {
    // 加入堆栈
    tracker_.pushTrackedObject(registered_object_);
  }

  ~ScopeTrackerScopeState() {
    // If ScopeTrackerScopeState is always used for managing tracked objects,
    // then the object popped off should be the object we registered.
    // 如果ScopeTrackerScopeState总是用于管理tracked objects，那么弹出的object
    // 应该是我们注册的对象
    tracker_.popTrackedObject(registered_object_);
  }

  // Make this object stack-only, it doesn't make sense for it
  // to be on the heap since it's tracking a stack of active operations.
  void* operator new(std::size_t) = delete;

private:
  const ScopeTrackedObject* registered_object_;
  Event::ScopeTracker& tracker_;
};

} // namespace Envoy
