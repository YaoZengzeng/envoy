#pragma once

#include <memory>
#include <string>

#include "envoy/common/pure.h"
#include "envoy/filesystem/filesystem.h"
#include "envoy/http/header_map.h"
#include "envoy/stream_info/stream_info.h"

#include "source/common/protobuf/protobuf.h"

namespace Envoy {
namespace AccessLog {

class AccessLogFile {
public:
  virtual ~AccessLogFile() = default;

  /**
   * Write data to the file.
   * 将日志数据写入文件
   */
  virtual void write(absl::string_view) PURE;

  /**
   * Reopen the file.
   */
  virtual void reopen() PURE;

  /**
   * Synchronously flush all pending data to disk.
   * 同步地将pending data刷入到磁盘
   */
  virtual void flush() PURE;
};

using AccessLogFileSharedPtr = std::shared_ptr<AccessLogFile>;

class AccessLogManager {
public:
  virtual ~AccessLogManager() = default;

  /**
   * Reopen all of the access log files.
   * 重新打开所有的access log文件
   */
  virtual void reopen() PURE;

  /**
   * Create a new access log file managed by the access log manager.
   * 创建一个新的access log文件，由access log manager管理
   * @param file_info specifies the file to create/open.
   * @return the opened file.
   */
  virtual AccessLogFileSharedPtr
  createAccessLog(const Envoy::Filesystem::FilePathAndType& file_info) PURE;
};

using AccessLogManagerPtr = std::unique_ptr<AccessLogManager>;

/**
 * Interface for access log filters.
 * access log filters的接口
 */
class Filter {
public:
  virtual ~Filter() = default;

  /**
   * Evaluate whether an access log should be written based on request and response data.
   * 评估一个access log是否应该被写入，基于request以及response
   * @return TRUE if the log should be written.
   */
  virtual bool evaluate(const StreamInfo::StreamInfo& info,
                        const Http::RequestHeaderMap& request_headers,
                        const Http::ResponseHeaderMap& response_headers,
                        const Http::ResponseTrailerMap& response_trailers) const PURE;
};

using FilterPtr = std::unique_ptr<Filter>;

/**
 * Abstract access logger for requests and connections.
 * 抽象的access logger用于请求和连接
 */
class Instance {
public:
  virtual ~Instance() = default;

  /**
   * Log a completed request.
   * 对一个完整的请求记录日志
   * @param request_headers supplies the incoming request headers after filtering.
   * @参数request_headers提供了在filtering之后的incoming request headers
   * @param response_headers supplies response headers.
   * @param response_trailers supplies response trailers.
   * @param stream_info supplies additional information about the request not
   * contained in the request headers.
   * @参数stream_info提供了关于请求的没有包含在request headers中的额外信息
   */
  virtual void log(const Http::RequestHeaderMap* request_headers,
                   const Http::ResponseHeaderMap* response_headers,
                   const Http::ResponseTrailerMap* response_trailers,
                   const StreamInfo::StreamInfo& stream_info) PURE;
};

using InstanceSharedPtr = std::shared_ptr<Instance>;

} // namespace AccessLog
} // namespace Envoy
