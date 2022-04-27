#include "source/common/tracing/http_tracer_manager_impl.h"

#include "source/common/config/utility.h"

namespace Envoy {
namespace Tracing {

HttpTracerManagerImpl::HttpTracerManagerImpl(
    Server::Configuration::TracerFactoryContextPtr factory_context)
    : factory_context_(std::move(factory_context)) {}

HttpTracerSharedPtr
HttpTracerManagerImpl::getOrCreateHttpTracer(const envoy::config::trace::v3::Tracing_Http* config) {
  if (!config) {
    return null_tracer_;
  }

  const auto cache_key = MessageUtil::hash(*config);
  // 根据哈希值从http_tracers_中寻找
  const auto it = http_tracers_.find(cache_key);
  if (it != http_tracers_.end()) {
    auto http_tracer = it->second.lock();
    if (http_tracer) { // HttpTracer might have been released since it's a weak reference
      return http_tracer;
    }
  }

  // Free memory held by expired weak references.
  //
  // Given that:
  //
  // * HttpTracer is obtained only once per listener lifecycle
  // * in a typical case, all listeners will have identical tracing configuration and, consequently,
  //   will share the same HttpTracer instance
  // * amount of memory held by an expired weak reference is minimal
  //
  // it seems reasonable to avoid introducing an external sweeper and only reclaim memory at
  // the moment when a new HttpTracer instance is about to be created.
  removeExpiredCacheEntries();

  // Initialize a new tracer.
  // 初始化一个新的tracer
  ENVOY_LOG(info, "instantiating a new tracer: {}", config->name());

  // Now see if there is a factory that will accept the config.
  // 看是否有一个factory会接收配置
  auto& factory =
      Envoy::Config::Utility::getAndCheckFactory<Server::Configuration::TracerFactory>(*config);
  ProtobufTypes::MessagePtr message = Envoy::Config::Utility::translateToFactoryConfig(
      *config, factory_context_->messageValidationVisitor(), factory);

  // 构建http tracer
  HttpTracerSharedPtr http_tracer = std::make_shared<Tracing::HttpTracerImpl>(
      // 构建trace driver
      factory.createTracerDriver(*message, *factory_context_),
      factory_context_->serverFactoryContext().localInfo());
  // 缓存http_tracer
  http_tracers_.emplace(cache_key, http_tracer); // cache a weak reference
  return http_tracer;
}

void HttpTracerManagerImpl::removeExpiredCacheEntries() {
  absl::erase_if(http_tracers_,
                 [](const std::pair<const std::size_t, std::weak_ptr<HttpTracer>>& entry) {
                   return entry.second.expired();
                 });
}

} // namespace Tracing
} // namespace Envoy
