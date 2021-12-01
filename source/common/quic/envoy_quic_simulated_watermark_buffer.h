#pragma once

#include <functional>

#include "source/common/common/assert.h"

#include "spdlog/spdlog.h"

namespace Envoy {
namespace Quic {

// A class, together with a stand alone buffer, used to achieve the purpose of WatermarkBuffer.
// Itself doesn't have buffer or bookkeep buffered bytes. But provided with buffered_bytes,
// it reacts upon crossing high/low watermarks.
// It's no-op if provided low and high watermark are 0.
// 一个类，与一个独立缓冲器一起，用于实现WatermarkBuffer的作用
// 它自己没有buffer或者bookkeep buffered bytes，但是提供了buffered_bytes，用于对high/low watermarks做出反应
// 如果提供的low以及high watermark为0，则是一个no-op
class EnvoyQuicSimulatedWatermarkBuffer {
public:
  EnvoyQuicSimulatedWatermarkBuffer(uint32_t low_watermark, uint32_t high_watermark,
                                    std::function<void()> below_low_watermark,
                                    std::function<void()> above_high_watermark,
                                    spdlog::logger& logger)
      : low_watermark_(low_watermark), high_watermark_(high_watermark),
        below_low_watermark_(std::move(below_low_watermark)),
        above_high_watermark_(std::move(above_high_watermark)), logger_(logger) {
    ASSERT((high_watermark == 0 && low_watermark == 0) || (high_watermark_ > low_watermark_));
  }

  uint32_t highWatermark() const { return high_watermark_; }

  uint32_t lowWatermark() const { return low_watermark_; }

  void checkHighWatermark(uint32_t bytes_buffered) {
    if (high_watermark_ > 0 && !is_full_ && bytes_buffered > high_watermark_) {
      // Transitioning from below low watermark to above high watermark.
      // 从low watermark转换到了high watermark
      ENVOY_LOG_TO_LOGGER(logger_, debug, "Buffered {} bytes, cross high watermark {}",
                          bytes_buffered, high_watermark_);
      is_full_ = true;
      above_high_watermark_();
    }
  }

  void checkLowWatermark(uint32_t bytes_buffered) {
    if (low_watermark_ > 0 && is_full_ && bytes_buffered < low_watermark_) {
      // Transitioning from above high watermark to below low watermark.
      // 从high watermark转换到了low watermark
      ENVOY_LOG_TO_LOGGER(logger_, debug, "Buffered {} bytes, cross low watermark {}",
                          bytes_buffered, low_watermark_);
      is_full_ = false;
      below_low_watermark_();
    }
  }

  // True after the buffer goes above high watermark and hasn't come down below low
  // watermark yet, even though the buffered data might be between high and low
  // watermarks.
  // 在buffer超过high watermark并且还没有低于low watermark的时候，返回true，即使缓存的数据
  // 可能在high和low watermarks之间
  bool isAboveHighWatermark() const { return is_full_; }

  // True before the buffer crosses the high watermark for the first time and after the buffer goes
  // below low watermark and hasn't come up above high watermark yet, even though the buffered data
  // might be between high and low watermarks.
  // 之前buffer超过了high watermark并且之后buffer到了low watermark并且还没有再次到high watermark，返回true
  // 即使buffered data可能处于high和low watermarks之间
  bool isBelowLowWatermark() const { return !is_full_; }

private:
  uint32_t low_watermark_{0};
  uint32_t high_watermark_{0};
  bool is_full_{false};
  std::function<void()> below_low_watermark_;
  std::function<void()> above_high_watermark_;
  spdlog::logger& logger_;
};

} // namespace Quic
} // namespace Envoy
