#pragma once

#include "envoy/common/pure.h"

namespace Envoy {
namespace Secret {

/**
 * Callbacks invoked by a dynamic secret provider.
 * 由动态的secret provider调用的Callbacks
 */
class SecretCallbacks {
public:
  virtual ~SecretCallbacks() = default;

  virtual void onAddOrUpdateSecret() PURE;
};

} // namespace Secret
} // namespace Envoy
