#pragma once

#include "envoy/common/pure.h"
#include "envoy/http/header_map.h"

namespace Envoy {
namespace Http {

/**
 * Fills headers with a date header.
 * 通过一个data header填充headers
 */
class DateProvider {
public:
  virtual ~DateProvider() = default;

  /**
   * Set the Date header potentially using a cached value.
   * 设置Data header，潜在地使用一个缓存的值
   * @param headers supplies the headers to fill.
   */
  virtual void setDateHeader(ResponseHeaderMap& headers) PURE;
};

} // namespace Http
} // namespace Envoy
