#pragma once

#include "envoy/buffer/buffer.h"
#include "envoy/common/pure.h"

namespace Envoy {
namespace Extensions {
namespace IoSocket {
namespace UserSpace {

/**
 * The interface for the peer as a writer and supplied read status query.
 * 接口用于将peer作为一个writer并且提供read status的查询
 */
class IoHandle {
public:
  virtual ~IoHandle() = default;

  /**
   * Set the flag to indicate no further write from peer.
   * 设置flag来表示不会有来自peer的更多写入
   */
  virtual void setWriteEnd() PURE;

  /**
   * @return true if the peer promise no more write.
   * @返回true，如果peer保证不会有更多的数据写入
   */
  virtual bool isPeerShutDownWrite() const PURE;

  /**
   * Raised when peer is destroyed. No further write to peer is allowed.
   */
  virtual void onPeerDestroy() PURE;

  /**
   * Notify that consumable data arrived. The consumable data can be either data to read, or the end
   * of stream event.
   * 通知consumable data到达了，consumable data可以是可读的数据，或者是stream event的结束
   */
  virtual void setNewDataAvailable() PURE;

  /**
   * @return the buffer to be written.
   * @返回要写入的buffer
   */
  virtual Buffer::Instance* getWriteBuffer() PURE;

  /**
   * @return true if more data is acceptable at the destination buffer.
   * @返回true，如果在destination buffer能够接受更多的数据
   */
  virtual bool isWritable() const PURE;

  /**
   * @return true if peer is valid and writable.
   * @返回true，如果peer是合法并且可写的
   */
  virtual bool isPeerWritable() const PURE;

  /**
   * Raised by the peer when the peer switch from high water mark to low.
   * 由peer调用，当peer从high watermakr转换到low
   */
  virtual void onPeerBufferLowWatermark() PURE;

  /**
   * @return true if the pending receive buffer is not empty or read_end is set.
   * @返回true，如果pending receive buffer不为空或者read_end被设置
   */
  virtual bool isReadable() const PURE;
};
} // namespace UserSpace
} // namespace IoSocket
} // namespace Extensions
} // namespace Envoy
