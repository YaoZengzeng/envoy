#pragma once

#include "envoy/config/trace/v3/http_tracer.pb.h"
#include "envoy/tracing/http_tracer.h"

namespace Envoy {
namespace Tracing {

/**
 * An HttpTracer manager which ensures existence of at most one
 * HttpTracer instance for a given configuration.
 * 一个HttpTracer manager，它确保对于一个给定的配置，最多只有一个HttpTracer实例存在
 */
class HttpTracerManager {
public:
  virtual ~HttpTracerManager() = default;

  /**
   * Get an existing HttpTracer or create a new one for a given configuration.
   * 获取一个已经存在的HttpTracer或者创建一个新的，对于一个给定的配置
   * @param config supplies the configuration for the tracing provider.
   * @return HttpTracerSharedPtr.
   */
  virtual HttpTracerSharedPtr
  getOrCreateHttpTracer(const envoy::config::trace::v3::Tracing_Http* config) PURE;
};

using HttpTracerManagerSharedPtr = std::shared_ptr<HttpTracerManager>;

} // namespace Tracing
} // namespace Envoy
