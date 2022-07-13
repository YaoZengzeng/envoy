#pragma once

#include <list>
#include <string>

#include "envoy/json/json_object.h"

namespace Envoy {
namespace Json {

class Factory {
public:
  /**
   * Constructs a Json Object from a string.
   * 从一个string构造一个Json对象
   */
  static ObjectSharedPtr loadFromString(const std::string& json);
};

} // namespace Json
} // namespace Envoy
