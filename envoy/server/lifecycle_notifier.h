#pragma once

#include <functional>

#include "envoy/common/pure.h"
#include "envoy/event/dispatcher.h"

namespace Envoy {
namespace Server {

class ServerLifecycleNotifier {
public:
  virtual ~ServerLifecycleNotifier() = default;

  /**
   * Stages of the envoy server instance lifecycle.
   * envoy server实例的生命周期的各个阶段
   */
  enum class Stage {
    /**
     * The server instance main thread is about to enter the dispatcher loop.
     * server实例的main thread准备进入dispatcher loop
     */
    Startup,

    /**
     * The server instance init manager has finished initialization.
     * server实例的init manager已经完成了初始化
     */
    PostInit,

    /**
     * The server instance is being shutdown and the dispatcher is about to exit.
     * server实例已经被关闭并且dispatcher准备退出
     * This provides listeners a last chance to run a callback on the main dispatcher.
     * 这给了listeners最后一次机会在main dispatcher中运行一个callback
     * Note: the server will wait for callbacks that registered to take a completion
     * before exiting the dispatcher loop.
     * 注意：server会等待注册的callbacks运行一个completion，在退出dispatcher之前
     * Note: callbacks that registered with a completion will only be notified for this
     * stage if the server did not prematurely shutdown before fully starting up (specifically
     * if the server shutdown before worker threads were started).
     */
    ShutdownExit
  };

  // A handle to a callback registration. Deleting this handle will unregister the callback.
  class Handle {
  public:
    virtual ~Handle() = default;
  };
  using HandlePtr = std::unique_ptr<Handle>;

  /**
   * Callback invoked when the server reaches a certain lifecycle stage.
   *
   * Instances of the second type which take an Event::PostCb parameter must post
   * that callback to the main dispatcher when they have finished processing of
   * the new lifecycle state. This is useful when the main dispatcher needs to
   * wait for registered callbacks to finish their work before continuing, e.g.,
   * during server shutdown.
   */
  using StageCallback = std::function<void()>;
  using StageCallbackWithCompletion = std::function<void(Event::PostCb)>;

  /**
   * Register a callback function that will be invoked on the main thread when
   * the specified stage is reached.
   *
   * The second version which takes a completion back is currently only supported
   * for the ShutdownExit stage.
   */
  virtual HandlePtr registerCallback(Stage stage, StageCallback callback) PURE;
  virtual HandlePtr registerCallback(Stage stage, StageCallbackWithCompletion callback) PURE;
};

} // namespace Server
} // namespace Envoy
