#pragma once

#include "envoy/buffer/buffer.h"
#include "envoy/config/core/v3/protocol.pb.h"
#include "envoy/event/dispatcher.h"
#include "envoy/http/codec.h"

#include "source/common/http/codec_helper.h"
#include "source/common/quic/envoy_quic_simulated_watermark_buffer.h"
#include "source/common/quic/envoy_quic_utils.h"
#include "source/common/quic/quic_filter_manager_connection_impl.h"
#include "source/common/quic/send_buffer_monitor.h"

namespace Envoy {
namespace Quic {

// Base class for EnvoyQuicServer|ClientStream.
// 对于EnvoyQuicServer|ClientStream的基类
class EnvoyQuicStream : public virtual Http::StreamEncoder,
                        public Http::MultiplexedStreamImplBase,
                        public SendBufferMonitor,
                        public HeaderValidator,
                        protected Logger::Loggable<Logger::Id::quic_stream> {
public:
  // |buffer_limit| is the high watermark of the stream send buffer, and the low
  // watermark will be half of it.
  // |buffer_limit|是stream的发送缓存的high watermakr，并且low watermark是它的一半
  EnvoyQuicStream(uint32_t buffer_limit, QuicFilterManagerConnectionImpl& filter_manager_connection,
                  std::function<void()> below_low_watermark,
                  std::function<void()> above_high_watermark, Http::Http3::CodecStats& stats,
                  const envoy::config::core::v3::Http3ProtocolOptions& http3_options)
        // 构建Http::MultiplexedStreamImplBase
      : Http::MultiplexedStreamImplBase(filter_manager_connection.dispatcher()), stats_(stats),
        http3_options_(http3_options),
        send_buffer_simulation_(buffer_limit / 2, buffer_limit, std::move(below_low_watermark),
                                std::move(above_high_watermark), ENVOY_LOGGER()),
        filter_manager_connection_(filter_manager_connection),
        async_stream_blockage_change_(
            filter_manager_connection.dispatcher().createSchedulableCallback(
                [this]() { switchStreamBlockState(); })) {}

  ~EnvoyQuicStream() override = default;

  // Http::StreamEncoder
  Stream& getStream() override { return *this; }

  // Http::Stream
  void readDisable(bool disable) override {
    bool status_changed{false};
    if (disable) {
      ++read_disable_counter_;
      if (read_disable_counter_ == 1) {
        status_changed = true;
      }
    } else {
      ASSERT(read_disable_counter_ > 0);
      --read_disable_counter_;
      if (read_disable_counter_ == 0) {
        status_changed = true;
      }
    }

    if (!status_changed) {
      return;
    }

    // If the status transiently changed from unblocked to blocked and then unblocked, the quic
    // stream will be spuriously unblocked and call OnDataAvailable(). This call shouldn't take any
    // effect because any available data should have been processed already upon arrival or they
    // were blocked by some condition other than flow control, i.e. Qpack decoding.
    // 如果status短暂地从unblocked转换为blocked，之后又unblocked，quic stream会虚假地unblocked并且调用onDataAvailable()
    // 这个调用不应产生任何效果，因为任何可用的数据都应该在接收的时候已经被处理了，或者他们应该除了flow control的其他原因阻塞了
    async_stream_blockage_change_->scheduleCallbackNextIteration();
  }

  void addCallbacks(Http::StreamCallbacks& callbacks) override {
    ASSERT(!local_end_stream_);
    addCallbacksHelper(callbacks);
  }
  void removeCallbacks(Http::StreamCallbacks& callbacks) override {
    removeCallbacksHelper(callbacks);
  }
  uint32_t bufferLimit() override { return send_buffer_simulation_.highWatermark(); }
  const Network::Address::InstanceConstSharedPtr& connectionLocalAddress() override {
    return connection()->connectionInfoProvider().localAddress();
  }

  void setAccount(Buffer::BufferMemoryAccountSharedPtr account) override {
    buffer_memory_account_ = account;
  }

  // SendBufferMonitor
  void updateBytesBuffered(size_t old_buffered_bytes, size_t new_buffered_bytes) override {
    if (new_buffered_bytes == old_buffered_bytes) {
      return;
    }
    // If buffered bytes changed, update stream and session's watermark book
    // keeping.
    // 如果缓存的字节发生了变更，更新stream以及session的watermark bookkeeping
    if (new_buffered_bytes > old_buffered_bytes) {
      send_buffer_simulation_.checkHighWatermark(new_buffered_bytes);
    } else {
      send_buffer_simulation_.checkLowWatermark(new_buffered_bytes);
    }
    filter_manager_connection_.updateBytesBuffered(old_buffered_bytes, new_buffered_bytes);
  }

  Http::HeaderUtility::HeaderValidationResult
  validateHeader(absl::string_view header_name, absl::string_view header_value) override {
    bool override_stream_error_on_invalid_http_message =
        http3_options_.override_stream_error_on_invalid_http_message().value();
    if (!Http::HeaderUtility::headerValueIsValid(header_value)) {
      return Http::HeaderUtility::HeaderValidationResult::REJECT;
    }
    if (header_name == "content-length") {
      size_t content_length = 0;
      Http::HeaderUtility::HeaderValidationResult result =
          Http::HeaderUtility::validateContentLength(
              header_value, override_stream_error_on_invalid_http_message,
              close_connection_upon_invalid_header_, content_length);
      content_length_ = content_length;
      return result;
    }
    return Http::HeaderUtility::HeaderValidationResult::ACCEPT;
  }

  absl::string_view responseDetails() override { return details_; }

  const StreamInfo::BytesMeterSharedPtr& bytesMeter() override { return bytes_meter_; }

protected:
  virtual void switchStreamBlockState() PURE;

  // Needed for ENVOY_STREAM_LOG.
  virtual uint32_t streamId() PURE;
  virtual Network::Connection* connection() PURE;
  // Either reset the stream or close the connection according to
  // should_close_connection and configured http3 options.
  virtual void
  onStreamError(absl::optional<bool> should_close_connection,
                quic::QuicRstStreamErrorCode rst = quic::QUIC_BAD_APPLICATION_PAYLOAD) PURE;

  // TODO(danzh) remove this once QUICHE enforces content-length consistency.
  void updateReceivedContentBytes(size_t payload_length, bool end_stream) {
    received_content_bytes_ += payload_length;
    if (!content_length_.has_value()) {
      return;
    }
    if (received_content_bytes_ > content_length_.value() ||
        (end_stream && received_content_bytes_ != content_length_.value() &&
         !(got_304_response_ && received_content_bytes_ == 0) && !(sent_head_request_))) {
      details_ = Http3ResponseCodeDetailValues::inconsistent_content_length;
      // Reset instead of closing the connection to align with nghttp2.
      onStreamError(false);
    }
  }

  // True once end of stream is propagated to Envoy. Envoy doesn't expect to be
  // notified more than once about end of stream. So once this is true, no need
  // to set it in the callback to Envoy stream any more.
  // 当end of stream传递到Envoy的时候，设置为true，Envoy不期望超过一次地被通知到end of stream
  // 因此一旦为true，则不需要再设置到Envoy stream的callback中
  bool end_stream_decoded_{false};
  // The latest state a QUIC stream blockage state change callback should look at. As
  // more readDisable() calls may happen between the callback is posted and it's
  // executed, the stream might be unblocked and blocked several times. If this
  // counter is 0, the callback should unblock the stream. Otherwise it should
  // block the stream.
  // 一个QUIC stream blockaget state change callback应该观察的最新状态
  // 如果计数为0，则callback应该对这个stream解除阻塞，否则它应该阻塞这个stream
  uint32_t read_disable_counter_{0u};

  Http::Http3::CodecStats& stats_;
  const envoy::config::core::v3::Http3ProtocolOptions& http3_options_;
  bool close_connection_upon_invalid_header_{false};
  absl::string_view details_;
  // TODO(kbaichoo): bind the account to the QUIC buffers to enable tracking of
  // memory allocated within QUIC buffers.
  Buffer::BufferMemoryAccountSharedPtr buffer_memory_account_ = nullptr;
  bool got_304_response_{false};
  bool sent_head_request_{false};

private:
  // Keeps track of bytes buffered in the stream send buffer in QUICHE and reacts
  // upon crossing high and low watermarks.
  // 追踪在QUICHE的stream send buffer中缓存的字节并且对高低水位做出反应
  // Its high watermark is also the buffer limit of stream read/write filters in
  // HCM.
  // 它的高水位同时也是HCM中stream read/write filters的buffer limit
  // There is no receive buffer simulation because Quic stream's
  // OnBodyDataAvailable() hands all the ready-to-use request data from stream sequencer to HCM
  // directly and buffers them in filters if needed. Itself doesn't buffer request data.
  // 没有对于receive buffer的模拟，因为Quic stream的OnBodyDataAvailable()将所有来自stream sequencer的
  // 请求数据直接发送给HCM并且缓存它们在filters中，如果有必要的话，它自己不缓存请求数据
  EnvoyQuicSimulatedWatermarkBuffer send_buffer_simulation_;

  QuicFilterManagerConnectionImpl& filter_manager_connection_;
  // Used to block or unblock stream in the next event loop. QUICHE doesn't like stream blockage
  // state change in its own call stack. And Envoy upstream doesn't like quic stream to be unblocked
  // in its callstack either because the stream will push data right away.
  // 用于在下一个event loop中阻塞或者非阻塞stream，QUICHE不喜欢stream blockage state在它自己的调用栈中变更
  // Envoy upstream也不喜欢quic stream在它的调用者unblocked，因为stream会立刻push data
  Event::SchedulableCallbackPtr async_stream_blockage_change_;

  StreamInfo::BytesMeterSharedPtr bytes_meter_{std::make_shared<StreamInfo::BytesMeter>()};
  absl::optional<size_t> content_length_;
  size_t received_content_bytes_{0};
};

} // namespace Quic
} // namespace Envoy
