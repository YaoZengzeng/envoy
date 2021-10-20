#include "source/extensions/io_socket/user_space/file_event_impl.h"

#include "source/common/common/assert.h"
#include "source/extensions/io_socket/user_space/io_handle.h"

namespace Envoy {
namespace Extensions {
namespace IoSocket {
namespace UserSpace {

FileEventImpl::FileEventImpl(Event::Dispatcher& dispatcher, Event::FileReadyCb cb, uint32_t events,
                             IoHandle& io_source)
    : schedulable_(dispatcher.createSchedulableCallback([this, cb]() {
        // 获取临时的events并且清零
        auto ephemeral_events = event_listener_.getAndClearEphemeralEvents();
        ENVOY_LOG(trace, "User space event {} invokes callbacks on events = {}",
                  static_cast<void*>(this), ephemeral_events);
        // 利用获取的events调用callbacks
        cb(ephemeral_events);
      })),
      io_source_(io_source) {
  setEnabled(events);
}

void FileEventImpl::activate(uint32_t events) {
  // Only supported event types are set.
  ASSERT((events & (Event::FileReadyType::Read | Event::FileReadyType::Write |
                    Event::FileReadyType::Closed)) == events);
  event_listener_.onEventActivated(events);
  // 调用scheduleCallback
  schedulable_->scheduleCallbackNextIteration();
}

void FileEventImpl::setEnabled(uint32_t events) {
  // Only supported event types are set.
  ASSERT((events & (Event::FileReadyType::Read | Event::FileReadyType::Write |
                    Event::FileReadyType::Closed)) == events);
  // Align with Event::FileEventImpl. Clear pending events on updates to the fd event mask to avoid
  // delivering events that are no longer relevant.
  // 和Event::FileEventImpl对齐，在更新时清除fd的event mask的pending events，来避免传递那些不再相关的events
  event_listener_.clearEphemeralEvents();
  event_listener_.setEnabledEvents(events);
  bool was_enabled = schedulable_->enabled();
  // Recalculate activated events.
  // 重新计算activated events
  uint32_t events_to_notify = 0;
  if ((events & Event::FileReadyType::Read) && (io_source_.isReadable() ||
                                                // Notify Read event when end-of-stream is received.
                                                io_source_.isPeerShutDownWrite())) {
    events_to_notify |= Event::FileReadyType::Read;
  }
  if ((events & Event::FileReadyType::Write) && io_source_.isPeerWritable()) {
    events_to_notify |= Event::FileReadyType::Write;
  }
  if ((events & Event::FileReadyType::Closed) && io_source_.isPeerShutDownWrite()) {
    events_to_notify |= Event::FileReadyType::Closed;
  }
  if (events_to_notify != 0) {
    activate(events_to_notify);
  } else {
    // 取消调度？
    schedulable_->cancel();
  }
  ENVOY_LOG(
      trace,
      "User space file event {} set enabled events {} and events {} is active. Will {} reschedule.",
      static_cast<void*>(this), events, was_enabled ? "not " : "");
}

void FileEventImpl::activateIfEnabled(uint32_t events) {
  ASSERT((events & (Event::FileReadyType::Read | Event::FileReadyType::Write |
                    Event::FileReadyType::Closed)) == events);
  // Filter out disabled events.
  // 过滤禁止的events
  uint32_t filtered_events = events & event_listener_.getEnabledEvents();
  if (filtered_events == 0) {
    return;
  }
  activate(filtered_events);
}
} // namespace UserSpace
} // namespace IoSocket
} // namespace Extensions
} // namespace Envoy
