#pragma once

#include <list>
#include <memory>

#include "envoy/network/connection.h"
#include "envoy/network/filter.h"
#include "envoy/network/socket.h"

#include "source/common/common/linked_object.h"

namespace Envoy {
namespace Network {

struct StreamBuffer {
  Buffer::Instance& buffer;
  const bool end_stream;
};

/**
 * Interface used to obtain read buffers.
 * 用于获取读缓存的接口
 */
class ReadBufferSource {
public:
  virtual ~ReadBufferSource() = default;

  /**
   * Fetch the read buffer for the source.
   */
  virtual StreamBuffer getReadBuffer() PURE;
};

/**
 * Interface used to obtain write buffers.
 */
class WriteBufferSource {
public:
  virtual ~WriteBufferSource() = default;

  /**
   * Fetch the write buffer for the source.
   */
  virtual StreamBuffer getWriteBuffer() PURE;
};

/**
 * Adapter that masquerades a given buffer instance as a ReadBufferSource.
 */
class FixedReadBufferSource : public ReadBufferSource {
public:
  FixedReadBufferSource(Buffer::Instance& data, bool end_stream)
      : data_(data), end_stream_(end_stream) {}

  StreamBuffer getReadBuffer() override { return {data_, end_stream_}; }

private:
  Buffer::Instance& data_;
  const bool end_stream_;
};

/**
 * Adapter that masquerades a given buffer instance as a WriteBufferSource.
 */
class FixedWriteBufferSource : public WriteBufferSource {
public:
  FixedWriteBufferSource(Buffer::Instance& data, bool end_stream)
      : data_(data), end_stream_(end_stream) {}

  StreamBuffer getWriteBuffer() override { return {data_, end_stream_}; }

private:
  Buffer::Instance& data_;
  const bool end_stream_;
};

/**
 * Connection enriched with methods for advanced cases, i.e. write data bypassing filter chain.
 * Connection有着更丰富的方法用于高级的例子，例如，写数据直接绕过filter chain
 *
 * Since FilterManager is only user of those methods for now, the class is named after it.
 * 因为FilterManager是这些方法唯一的用户因此这个类以它命名
 */
class FilterManagerConnection : public virtual Connection,
                                public ReadBufferSource,
                                public WriteBufferSource {
public:
  ~FilterManagerConnection() override = default;

  /**
   * Write data to the connection bypassing filter chain.
   * 将数据写入连接，直接跳过filter chain
   *
   * I.e., consider a scenario where iteration over the filter chain is stopped at some point
   * and later is resumed via a call to WriteFilterCallbacks::injectWriteDataToFilterChain().
   * 考虑一个场景，当迭代遍历filter chain的时候停在某个点，之后再调用WriteFilterCallbacks::injectWriteDataToFilterChain()
   * 继续
   * 
   *
   * @param data supplies the data to write to the connection.
   * @参数data提供了用于写入到连接的数据
   * @param end_stream supplies whether this is the last byte to write on the connection.
   * @参数end_stream提供了是否这是最后字节写入到连接中
   */
  virtual void rawWrite(Buffer::Instance& data, bool end_stream) PURE;
};

/**
 * This is a filter manager for TCP (L4) filters. It is split out for ease of testing.
 * 这是一个filter manager用于TCP filters，为了便于测试，它被分开了
 */
class FilterManagerImpl {
public:
  FilterManagerImpl(FilterManagerConnection& connection, const Socket& socket)
        // 构造函数只需要初始化connection_和socket_
      : connection_(connection), socket_(socket) {}

  void addWriteFilter(WriteFilterSharedPtr filter);
  void addFilter(FilterSharedPtr filter);
  void addReadFilter(ReadFilterSharedPtr filter);
  void removeReadFilter(ReadFilterSharedPtr filter);
  bool initializeReadFilters();
  void onRead();
  FilterStatus onWrite();

private:
  // 构建ActiveReadFilter
  struct ActiveReadFilter : public ReadFilterCallbacks, LinkedObject<ActiveReadFilter> {
    ActiveReadFilter(FilterManagerImpl& parent, ReadFilterSharedPtr filter)
        : parent_(parent), filter_(filter) {}

    // 提供接口，用于让network filter能够获取connection, socket等信息
    Connection& connection() override { return parent_.connection_; }
    const Socket& socket() override { return parent_.socket_; }
    void continueReading() override { parent_.onContinueReading(this, parent_.connection_); }
    void injectReadDataToFilterChain(Buffer::Instance& data, bool end_stream) override {
      FixedReadBufferSource buffer_source{data, end_stream};
      parent_.onContinueReading(this, buffer_source);
    }
    Upstream::HostDescriptionConstSharedPtr upstreamHost() override {
      return parent_.host_description_;
    }
    void upstreamHost(Upstream::HostDescriptionConstSharedPtr host) override {
      parent_.host_description_ = host;
    }

    // 包含了指向Filter Manager和Read Filter的成员
    FilterManagerImpl& parent_;
    ReadFilterSharedPtr filter_;
    // 是否初始化完成
    bool initialized_{};
  };

  using ActiveReadFilterPtr = std::unique_ptr<ActiveReadFilter>;

  // 构建ActiveWriteFilter
  struct ActiveWriteFilter : public WriteFilterCallbacks, LinkedObject<ActiveWriteFilter> {
    ActiveWriteFilter(FilterManagerImpl& parent, WriteFilterSharedPtr filter)
        : parent_(parent), filter_(std::move(filter)) {}

    Connection& connection() override { return parent_.connection_; }
    const Socket& socket() override { return parent_.socket_; }
    void injectWriteDataToFilterChain(Buffer::Instance& data, bool end_stream) override {
      FixedWriteBufferSource buffer_source{data, end_stream};
      parent_.onResumeWriting(this, buffer_source);
    }

    FilterManagerImpl& parent_;
    WriteFilterSharedPtr filter_;
  };

  using ActiveWriteFilterPtr = std::unique_ptr<ActiveWriteFilter>;

  void onContinueReading(ActiveReadFilter* filter, ReadBufferSource& buffer_source);

  FilterStatus onWrite(ActiveWriteFilter* filter, WriteBufferSource& buffer_source);
  void onResumeWriting(ActiveWriteFilter* filter, WriteBufferSource& buffer_source);

  // filers对应的connection
  FilterManagerConnection& connection_;
  const Socket& socket_;
  Upstream::HostDescriptionConstSharedPtr host_description_;
  // 包含的upstream_filters_和downstream_filters_
  std::list<ActiveReadFilterPtr> upstream_filters_;
  std::list<ActiveWriteFilterPtr> downstream_filters_;
};

} // namespace Network
} // namespace Envoy
