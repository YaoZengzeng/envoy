#include "source/common/singleton/manager_impl.h"

#include "envoy/registry/registry.h"

#include "source/common/common/assert.h"
#include "source/common/common/fmt.h"

namespace Envoy {
namespace Singleton {

InstanceSharedPtr ManagerImpl::get(const std::string& name, SingletonFactoryCb cb) {
  ASSERT(run_tid_ == thread_factory_.currentThreadId());

  if (nullptr == Registry::FactoryRegistry<Registration>::getFactory(name)) {
    PANIC(fmt::format("invalid singleton name '{}'. Make sure it is registered.", name));
  }

  if (nullptr == singletons_[name].lock()) {
    // 调用回调函数获取一个实例并且保存在singletons_[]中
    InstanceSharedPtr singleton = cb();
    singletons_[name] = singleton;
    return singleton;
  } else {
    return singletons_[name].lock();
  }
}

} // namespace Singleton
} // namespace Envoy
