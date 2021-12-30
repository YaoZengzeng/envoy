#pragma once

#include <memory>

#include "envoy/common/pure.h"
#include "envoy/config/listener/v3/listener.pb.h"
#include "envoy/server/filter_config.h"

namespace Envoy {
namespace Server {

/**
 * Handles FilterChainFactoryContext creation. It is used by a listener to add a new filter chain
 * without worrying about the lifetime of each factory context.
 * 处理FilterChainFactoryContext的创建，它由一个listener用于增加一个新的filter chain而不用担心
 * 每个factory context的生命周期
 */
class FilterChainFactoryContextCreator {
public:
  virtual ~FilterChainFactoryContextCreator() = default;

  /**
   * Generate the filter chain factory context from proto. Note the caller does not own the filter
   * chain context.
   * 从proto产生filter chain factory context，注意调用者不拥有filter chain context
   */
  virtual Configuration::FilterChainFactoryContextPtr createFilterChainFactoryContext(
      const ::envoy::config::listener::v3::FilterChain* const filter_chain) PURE;
};

} // namespace Server
} // namespace Envoy
