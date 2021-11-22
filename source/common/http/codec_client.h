#pragma once

#include <cstdint>
#include <list>
#include <memory>

#include "envoy/common/random_generator.h"
#include "envoy/event/deferred_deletable.h"
#include "envoy/event/timer.h"
#include "envoy/http/codec.h"
#include "envoy/network/connection.h"
#include "envoy/network/filter.h"
#include "envoy/upstream/upstream.h"

#include "source/common/common/assert.h"
#include "source/common/common/linked_object.h"
#include "source/common/common/logger.h"
#include "source/common/http/codec_wrappers.h"
#include "source/common/network/filter_impl.h"

namespace Envoy {
namespace Http {

/**
 * Callbacks specific to a codec client.
 * 特定于codec client的回调函数
 */
class CodecClientCallbacks {
public:
  virtual ~CodecClientCallbacks() = default;

  // Called in onPreDecodeComplete
  // 在onPreDecodeComplate内被调用
  virtual void onStreamPreDecodeComplete() {}

  /**
   * Called every time an owned stream is destroyed, whether complete or not.
   * 在一个owned stream被摧毁的时候被调用，不管是否完成
   */
  virtual void onStreamDestroy() PURE;

  /**
   * Called when a stream is reset by the client.
   * 当stream被client重置的时候被调用
   * @param reason supplies the reset reason.
   */
  virtual void onStreamReset(StreamResetReason reason) PURE;
};

/**
 * This is an HTTP client that multiple stream management and underlying connection management
 * across multiple HTTP codec types.
 * 这是一个HTTP client，包括多stream管理以及底层的连接管理，跨多种HTTP codec类型
 */
class CodecClient : protected Logger::Loggable<Logger::Id::client>,
                    public Http::ConnectionCallbacks,
                    public Network::ConnectionCallbacks,
                    public Event::DeferredDeletable {
public:
  /**
   * Type of HTTP codec to use.
   */
  // This is a legacy alias.
  using Type = Envoy::Http::CodecType;

  ~CodecClient() override;

  /**
   * Add a connection callback to the underlying network connection.
   * 增加一个connection callback到底层的网络连接
   */
  void addConnectionCallbacks(Network::ConnectionCallbacks& cb) {
    connection_->addConnectionCallbacks(cb);
  }

  /**
   * Return if half-close semantics are enabled on the underlying connection.
   */
  bool isHalfCloseEnabled() { return connection_->isHalfCloseEnabled(); }

  /**
   * Close the underlying network connection. This is immediate and will not attempt to flush any
   * pending write data.
   */
  void close();

  /**
   * Send a codec level go away indication to the peer.
   * 向对端发送一个codec级别的go away 
   */
  void goAway() { codec_->goAway(); }

  /**
   * @return the underlying connection ID.
   * @返回底层连接的ID
   */
  uint64_t id() const { return connection_->id(); }

  /**
   * @return the underlying codec protocol.
   * @返回底层的编码协议
   */
  Protocol protocol() { return codec_->protocol(); }

  /**
   * @return the underlying connection error.
   * @返回底层的连接错误
   */
  absl::string_view connectionFailureReason() { return connection_->transportFailureReason(); }

  /**
   * @return size_t the number of outstanding requests that have not completed or been reset.
   * @返回发出的还没有完成或者被重置的请求的数目
   */
  size_t numActiveRequests() { return active_requests_.size(); }

  /**
   * Create a new stream. Note: The CodecClient will NOT buffer multiple requests for HTTP1
   * connections. Thus, calling newStream() before the previous request has been fully encoded
   * is an error. Pipelining is supported however.
   * 创建一个新的stream，注意：CodecClient不会为HTTP1连接缓存多个requests，因此，在前一个请求被完全编码
   * 之前调用newStream()是一个错误，但是Pilelining还是支持的，无论如何
   * @param response_decoder supplies the decoder to use for response callbacks.
   * @return StreamEncoder& the encoder to use for encoding the request.
   */
  RequestEncoder& newStream(ResponseDecoder& response_decoder);

  // 设置network stats
  void setConnectionStats(const Network::Connection::ConnectionStats& stats) {
    connection_->setConnectionStats(stats);
  }

  void setCodecClientCallbacks(CodecClientCallbacks& callbacks) {
    codec_client_callbacks_ = &callbacks;
  }

  void setCodecConnectionCallbacks(Http::ConnectionCallbacks& callbacks) {
    codec_callbacks_ = &callbacks;
  }

  bool remoteClosed() const { return remote_closed_; }

  CodecType type() const { return type_; }

  // Note this is the L4 stream info, not L7.
  // 注意这是L4的stream info，不是L7的
  const StreamInfo::StreamInfo& streamInfo() { return connection_->streamInfo(); }

protected:
  /**
   * Create a codec client and connect to a remote host/port.
   * 创建一个codec client并且连接到一个远程的host/port
   * @param type supplies the codec type.
   * @param connection supplies the connection to communicate on.
   * @param host supplies the owning host.
   */
  CodecClient(CodecType type, Network::ClientConnectionPtr&& connection,
              Upstream::HostDescriptionConstSharedPtr host, Event::Dispatcher& dispatcher);

  /**
   * Connect to the host.
   * Needs to be called after codec_ is instantiated.
   * 连接host，需要在codec_初始化之后被调用
   */
  void connect();

  // Http::ConnectionCallbacks
  void onGoAway(GoAwayErrorCode error_code) override {
    if (codec_callbacks_) {
      codec_callbacks_->onGoAway(error_code);
    }
  }
  void onSettings(ReceivedSettings& settings) override {
    if (codec_callbacks_) {
      codec_callbacks_->onSettings(settings);
    }
  }

  void onIdleTimeout() {
    host_->cluster().stats().upstream_cx_idle_timeout_.inc();
    close();
  }

  void disableIdleTimer() {
    if (idle_timer_ != nullptr) {
      idle_timer_->disableTimer();
    }
  }

  void enableIdleTimer() {
    if (idle_timer_ != nullptr) {
      idle_timer_->enableTimer(idle_timeout_.value());
    }
  }

  const CodecType type_;
  // The order of host_, connection_, and codec_ matter as during destruction each can refer to
  // the previous, at least in tests.
  Upstream::HostDescriptionConstSharedPtr host_;
  // 这里包含客户端连接的指针
  Network::ClientConnectionPtr connection_;
  // 客户端连接
  // 在CodecClientProd中被初始化
  ClientConnectionPtr codec_;
  Event::TimerPtr idle_timer_;
  const absl::optional<std::chrono::milliseconds> idle_timeout_;

private:
  /**
   * Wrapper read filter to drive incoming connection data into the codec. We could potentially
   * support other filters in the future.
   * read filter的Wrapper用来驱动将到来的连接数据到codec，在以后我们可能驱动其他的filters
   */
  struct CodecReadFilter : public Network::ReadFilterBaseImpl {
    CodecReadFilter(CodecClient& parent) : parent_(parent) {}

    // Network::ReadFilter
    Network::FilterStatus onData(Buffer::Instance& data, bool end_stream) override {
      parent_.onData(data);
      if (end_stream && parent_.isHalfCloseEnabled()) {
        // Note that this results in the connection closed as if it was closed
        // locally, it would be more correct to convey the end stream to the
        // response decoder, but it would require some refactoring.
        parent_.close();
      }
      return Network::FilterStatus::StopIteration;
    }

    CodecClient& parent_;
  };

  struct ActiveRequest;

  /**
   * Wrapper for an outstanding request. Designed for handling stream multiplexing.
   */
  struct ActiveRequest : LinkedObject<ActiveRequest>,
                         public Event::DeferredDeletable,
                         public StreamCallbacks,
                         public ResponseDecoderWrapper {
    ActiveRequest(CodecClient& parent, ResponseDecoder& inner)
        : ResponseDecoderWrapper(inner), parent_(parent) {}

    // StreamCallbacks
    void onResetStream(StreamResetReason reason, absl::string_view) override {
      parent_.onReset(*this, reason);
    }
    void onAboveWriteBufferHighWatermark() override {}
    void onBelowWriteBufferLowWatermark() override {}

    // StreamDecoderWrapper
    void onPreDecodeComplete() override { parent_.responsePreDecodeComplete(*this); }
    void onDecodeComplete() override {}

    RequestEncoder* encoder_{};
    CodecClient& parent_;
  };

  using ActiveRequestPtr = std::unique_ptr<ActiveRequest>;

  /**
   * Called when a response finishes decoding. This is called *before* forwarding on to the
   * wrapped decoder.
   */
  void responsePreDecodeComplete(ActiveRequest& request);

  void deleteRequest(ActiveRequest& request);
  void onReset(ActiveRequest& request, StreamResetReason reason);
  void onData(Buffer::Instance& data);

  // Network::ConnectionCallbacks
  void onEvent(Network::ConnectionEvent event) override;
  // Pass watermark events from the connection on to the codec which will pass it to the underlying
  // streams.
  void onAboveWriteBufferHighWatermark() override {
    codec_->onUnderlyingConnectionAboveWriteBufferHighWatermark();
  }
  void onBelowWriteBufferLowWatermark() override {
    codec_->onUnderlyingConnectionBelowWriteBufferLowWatermark();
  }

  std::list<ActiveRequestPtr> active_requests_;
  Http::ConnectionCallbacks* codec_callbacks_{};
  CodecClientCallbacks* codec_client_callbacks_{};
  bool connected_{};
  bool remote_closed_{};
  bool protocol_error_{false};
  bool connect_called_{false};
};

using CodecClientPtr = std::unique_ptr<CodecClient>;

/**
 * Production implementation that installs a real codec.
 * 生产级实现，用于安装一个真正的codec
 */
class CodecClientProd : public CodecClient {
public:
  CodecClientProd(CodecType type, Network::ClientConnectionPtr&& connection,
                  Upstream::HostDescriptionConstSharedPtr host, Event::Dispatcher& dispatcher,
                  Random::RandomGenerator& random_generator);
};

} // namespace Http
} // namespace Envoy
