#pragma once

#include <string>

#include "envoy/access_log/access_log.h"
#include "envoy/config/typed_config.h"
#include "envoy/server/filter_config.h"

#include "source/common/protobuf/protobuf.h"

namespace Envoy {
namespace Server {
namespace Configuration {

/**
 * Implemented for each AccessLog::Instance and registered via Registry::registerFactory or the
 * convenience class RegisterFactory.
 * 由每个AccessLog::Instance实现并且通过Registry::registerFactory或者RegistryFactory实现
 */
class AccessLogInstanceFactory : public Config::TypedFactory {
public:
  ~AccessLogInstanceFactory() override = default;

  /**
   * Create a particular AccessLog::Instance implementation from a config proto. If the
   * implementation is unable to produce a factory with the provided parameters, it should throw an
   * EnvoyException. The returned pointer should never be nullptr.
   * 创建一个特定的AccessLog::Instance实现，从一个config proto
   * @param config the custom configuration for this access log type.
   * @param filter filter to determine whether a particular request should be logged. If no filter
   * was specified in the configuration, argument will be nullptr.
   * @参数filter是用来决定一个特定的请求是否应该被logged，如果没有在配置中指定filter，参数为nullptr
   * @param context general filter context through which persistent resources can be accessed.
   */
  virtual AccessLog::InstanceSharedPtr createAccessLogInstance(const Protobuf::Message& config,
                                                               AccessLog::FilterPtr&& filter,
                                                               CommonFactoryContext& context) PURE;

  std::string category() const override { return "envoy.access_loggers"; }
};

} // namespace Configuration
} // namespace Server
} // namespace Envoy
