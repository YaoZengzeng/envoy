#pragma once

#include "envoy/event/dispatcher.h"
#include "envoy/server/overload/overload_manager.h"
#include "envoy/stats/scope.h"
#include "envoy/stats/stats.h"

namespace Envoy {
namespace Memory {

/**
 * A utility class to periodically attempt to shrink the heap by releasing free memory
 * to the system if the "shrink heap" overload action has been configured and triggered.
 * 一个工具类用于阶段性地shrink the heap，通过释放free memory到系统，如果在配置中指定了"shrink heap"
 * overload action并且被触发了
 */
class HeapShrinker {
public:
  HeapShrinker(Event::Dispatcher& dispatcher, Server::OverloadManager& overload_manager,
               Envoy::Stats::Scope& stats);

private:
  void shrinkHeap();

  bool active_;
  Envoy::Stats::Counter* shrink_counter_;
  Envoy::Event::TimerPtr timer_;
};

} // namespace Memory
} // namespace Envoy
