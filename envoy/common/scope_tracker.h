#pragma once

#include <ostream>

#include "envoy/common/pure.h"

namespace Envoy {

/*
 * An interface for tracking the scope of work. Implementors of this interface
 * can be registered to the dispatcher when they're active on the stack. If a
 * fatal error occurs while they were active, the dumpState method will be
 * called.
 * 一个接口用于追踪scope of work，这个接口的实现者会注册到dispatcher，当它们在stack中处于活跃状态时
 * 如果当它们在活跃状态时有一个fatal error发生了，dumpState方法会被调用
 *
 * Currently this is only used for the L4 network connection and L7 stream.
 * 当前它只用于L4的网络连接以及L7的stream
 */
class ScopeTrackedObject {
public:
  virtual ~ScopeTrackedObject() = default;

  /**
   * Dump debug state of the object in question to the provided ostream.
   *
   * This is called on Envoy fatal errors, so should do minimal memory allocation.
   *
   * @param os the ostream to output to.
   * @param indent_level how far to indent, for pretty-printed classes and subclasses.
   */
  virtual void dumpState(std::ostream& os, int indent_level = 0) const PURE;
};

} // namespace Envoy
