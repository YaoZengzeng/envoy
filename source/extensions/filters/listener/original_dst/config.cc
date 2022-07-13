#include <string>

#include "envoy/extensions/filters/listener/original_dst/v3/original_dst.pb.h"
#include "envoy/extensions/filters/listener/original_dst/v3/original_dst.pb.validate.h"
#include "envoy/registry/registry.h"
#include "envoy/server/filter_config.h"

#include "source/extensions/filters/listener/original_dst/original_dst.h"

namespace Envoy {
namespace Extensions {
namespace ListenerFilters {
namespace OriginalDst {

/**
 * Config registration for the original dst filter. @see NamedNetworkFilterConfigFactory.
 * 对于original dst filter的Config注册
 */
class OriginalDstConfigFactory : public Server::Configuration::NamedListenerFilterConfigFactory {
public:
  // NamedListenerFilterConfigFactory
  Network::ListenerFilterFactoryCb createListenerFilterFactoryFromProto(
      const Protobuf::Message&,
      const Network::ListenerFilterMatcherSharedPtr& listener_filter_matcher,
      Server::Configuration::ListenerFactoryContext& context) override {
#ifdef WIN32
    // On Windows we need to do some extra validation for the Original Destination filter.
    // 对于Original Destination filter我们需要做一些额外的校验
    // In particular we need to check if:
    // 特别地，我们需要检查是否：
    // 1. The platform supports the original destination feature
    // 1. The platform支持original destination特性
    // 2. The `traffic_direction` property is set on the listener. This is required to redirect the
    // traffic.
    // 2. `traffic_direction`特性在listener上设置，这对于转发流量是必须的
    if (context.listenerConfig().direction() == envoy::config::core::v3::UNSPECIFIED) {
      throw EnvoyException("[Windows] Setting original destination filter on a listener without "
                           "specifying the traffic_direction."
                           "Configure the traffic_direction listener option");
    }
    if (!Platform::win32SupportsOriginalDestination()) {
      throw EnvoyException("[Windows] Envoy was compiled without support for `SO_ORIGINAL_DST`, "
                           "the original destination filter cannot be used");
    }
#endif

    return [listener_filter_matcher, traffic_direction = context.listenerConfig().direction()](
               Network::ListenerFilterManager& filter_manager) -> void {
      filter_manager.addAcceptFilter(listener_filter_matcher,
                                     std::make_unique<OriginalDstFilter>(traffic_direction));
    };
  }

  ProtobufTypes::MessagePtr createEmptyConfigProto() override {
    return std::make_unique<envoy::extensions::filters::listener::original_dst::v3::OriginalDst>();
  }

  std::string name() const override { return "envoy.filters.listener.original_dst"; }
};

/**
 * Static registration for the original dst filter. @see RegisterFactory.
 */
REGISTER_FACTORY(OriginalDstConfigFactory, Server::Configuration::NamedListenerFilterConfigFactory){
    "envoy.listener.original_dst"};

} // namespace OriginalDst
} // namespace ListenerFilters
} // namespace Extensions
} // namespace Envoy
