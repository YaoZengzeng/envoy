#include "source/common/event/schedulable_cb_impl.h"

#include "source/common/common/assert.h"

#include "event2/event.h"

namespace Envoy {
namespace Event {

SchedulableCallbackImpl::SchedulableCallbackImpl(Libevent::BasePtr& libevent,
                                                 std::function<void()> cb)
    : cb_(cb) {
  ASSERT(cb_);
  // 构建raw_event_
  evtimer_assign(
      &raw_event_, libevent.get(),
      [](evutil_socket_t, short, void* arg) -> void {
        SchedulableCallbackImpl* cb = static_cast<SchedulableCallbackImpl*>(arg);
        // 调用SchedulableCallbackImpl的回调函数
        cb->cb_();
      },
      this);
}

void SchedulableCallbackImpl::scheduleCallbackCurrentIteration() {
  if (enabled()) {
    return;
  }
  // event_active directly adds the event to the end of the work queue so it executes in the current
  // iteration of the event loop.
  // event_active直接将event加入work queue的最后，这样它就在event loop的当前迭代中执行
  event_active(&raw_event_, EV_TIMEOUT, 0);
}

void SchedulableCallbackImpl::scheduleCallbackNextIteration() {
  if (enabled()) {
    return;
  }
  // libevent computes the list of timers to move to the work list after polling for fd events, but
  // iteration through the work list starts. Zero delay timers added while iterating through the
  // work list execute on the next iteration of the event loop.
  // libevent计算一系列的timers并将它们移入work list，在轮询fd事件之后，但是在迭代work list开始之前
  // 添加Zero delay timers，当遍历work list，在event loop在下一次迭代执行的时候
  const timeval zero_tv{};
  event_add(&raw_event_, &zero_tv);
}

// 将事件从libevent中删除，因此callback也不会再被调度
void SchedulableCallbackImpl::cancel() { event_del(&raw_event_); }

// 如果raw_event不是出于pending状态，则说明它在运行
bool SchedulableCallbackImpl::enabled() { return 0 != evtimer_pending(&raw_event_, nullptr); }

} // namespace Event
} // namespace Envoy
