#pragma once

#include <ostream>

#include "envoy/common/pure.h"

namespace Envoy {

/*
 * An interface for tracking the scope of work. Implementors of this interface
 * can be registered to the dispatcher when they're active on the stack. If a
 * fatal error occurs while they were active, the dumpState method will be
 * called.
 * 一个接口用于追踪scope of work，这个接口的实现者可以注册到dispatcher，当它们在stack中活跃的时候
 * 如果当它们处于活跃状态时，发生了fatal error，dumpState会被调用
 *
 * Currently this is only used for the L4 network connection and L7 stream.
 * 当前只用于L4的网络连接以及L7的stream
 */
class ScopeTrackedObject {
public:
  virtual ~ScopeTrackedObject() = default;

  /**
   * Dump debug state of the object in question to the provided ostream.
   *
   * This is called on Envoy fatal errors, so should do minimal memory allocation.
   * 这是在Envoy fatal errors时被调用，因此应该做最小的内存申请
   *
   * @param os the ostream to output to.
   * @param indent_level how far to indent, for pretty-printed classes and subclasses.
   */
  virtual void dumpState(std::ostream& os, int indent_level = 0) const PURE;
};

} // namespace Envoy
