#pragma once

#include <cstdint>
#include <limits>
#include <memory>

#include "envoy/buffer/buffer.h"
#include "envoy/common/pure.h"
#include "envoy/grpc/status.h"
#include "envoy/http/header_formatter.h"
#include "envoy/http/header_map.h"
#include "envoy/http/metadata_interface.h"
#include "envoy/http/protocol.h"
#include "envoy/http/stream_reset_handler.h"
#include "envoy/network/address.h"
#include "envoy/stream_info/stream_info.h"

#include "source/common/http/status.h"

namespace Envoy {
namespace Http {

enum class CodecType { HTTP1, HTTP2, HTTP3 };

namespace Http1 {
struct CodecStats;
}

namespace Http2 {
struct CodecStats;
}

namespace Http3 {
struct CodecStats;
}

// Legacy default value of 60K is safely under both codec default limits.
static constexpr uint32_t DEFAULT_MAX_REQUEST_HEADERS_KB = 60;
// Default maximum number of headers.
static constexpr uint32_t DEFAULT_MAX_HEADERS_COUNT = 100;

const char MaxRequestHeadersCountOverrideKey[] =
    "envoy.reloadable_features.max_request_headers_count";
const char MaxResponseHeadersCountOverrideKey[] =
    "envoy.reloadable_features.max_response_headers_count";

class Stream;

/**
 * Error codes used to convey the reason for a GOAWAY.
 */
enum class GoAwayErrorCode {
  NoError,
  Other,
};

/**
 * Stream encoder options specific to HTTP/1.
 */
class Http1StreamEncoderOptions {
public:
  virtual ~Http1StreamEncoderOptions() = default;

  /**
   * Force disable chunk encoding, even if there is no known content length. This effectively forces
   * HTTP/1.0 behavior in which the connection will need to be closed to indicate end of stream.
   */
  virtual void disableChunkEncoding() PURE;
};

using Http1StreamEncoderOptionsOptRef =
    absl::optional<std::reference_wrapper<Http1StreamEncoderOptions>>;

/**
 * Encodes an HTTP stream. This interface contains methods common to both the request and response
 * path.
 * 对一个HTTP stream进行编码，这个接口包含了对于request和response路径通用的方法
 * TODO(mattklein123): Consider removing the StreamEncoder interface entirely and just duplicating
 * the methods in both the request/response path for simplicity.
 */
class StreamEncoder {
public:
  virtual ~StreamEncoder() = default;

  /**
   * Encode a data frame.
   * 对一个data frame进行编码
   * @param data supplies the data to encode. The data may be moved by the encoder.
   * @param end_stream supplies whether this is the last data frame.
   */
  virtual void encodeData(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * @return Stream& the backing stream.
   * @返回Stream&，即背后的stream
   */
  virtual Stream& getStream() PURE;

  /**
   * Encode metadata.
   * 对元数据进行编码
   * @param metadata_map_vector is the vector of metadata maps to encode.
   */
  virtual void encodeMetadata(const MetadataMapVector& metadata_map_vector) PURE;

  /**
   * Return the HTTP/1 stream encoder options if applicable. If the stream is not HTTP/1 returns
   * absl::nullopt.
   * 返回HTTP/1的stream encoder options，如果可用的话，如果stream不是HTTP/1返回absl::nullopt
   */
  virtual Http1StreamEncoderOptionsOptRef http1StreamEncoderOptions() PURE;
};

/**
 * Stream encoder used for sending a request (client to server). Virtual inheritance is required
 * due to a parallel implementation split between the shared base class and the derived class.
 * 用于发送一个请求的Stream encoder（客户端到服务端）
 */
class RequestEncoder : public virtual StreamEncoder {
public:
  /**
   * Encode headers, optionally indicating end of stream.
   * 对headers进行编码，可选地表示stream的结束
   * @param headers supplies the header map to encode. Must have required HTTP headers.
   * @param end_stream supplies whether this is a header only request.
   * @return Status indicating whether encoding succeeded. Encoding will fail if request
   * headers are missing required HTTP headers (method, path for non-CONNECT, host for CONNECT).
   * @返回Status表示编码是否成功，Encoding会失败，如果请求的headers中缺失一些必须的HTTP headers（method，对于non-CONNECT
   * 的path，以及对于CONNECT请求的host）
   */
  virtual Status encodeHeaders(const RequestHeaderMap& headers, bool end_stream) PURE;

  /**
   * Encode trailers. This implicitly ends the stream.
   * 对trailers进行编码，这隐式地意味着stream的结束
   * @param trailers supplies the trailers to encode.
   */
  virtual void encodeTrailers(const RequestTrailerMap& trailers) PURE;

  /**
   * Enable TCP Tunneling.
   * 使能TCP隧道
   */
  virtual void enableTcpTunneling() PURE;
};

/**
 * Stream encoder used for sending a response (server to client). Virtual inheritance is required
 * due to a parallel implementation split between the shared base class and the derived class.
 * 用于发送一个response的Stream encoder（server发往client）
 */
class ResponseEncoder : public virtual StreamEncoder {
public:
  /**
   * Encode supported 1xx headers.
   * Currently 100-Continue, 102-Processing, and 103-Early-Data headers are supported.
   * @param headers supplies the 1xx header map to encode.
   */
  virtual void encode1xxHeaders(const ResponseHeaderMap& headers) PURE;

  /**
   * Encode headers, optionally indicating end of stream. Response headers must
   * have a valid :status set.
   * 对headers进行编码，可选地表示stream的结束，Response headers必须有一个合法的:status集合
   * @param headers supplies the header map to encode.
   * @参数headers提供了用于encode的header map
   * @param end_stream supplies whether this is a header only response.
   * @参数end_stream表明这是否是一个header only response
   */
  virtual void encodeHeaders(const ResponseHeaderMap& headers, bool end_stream) PURE;

  /**
   * Encode trailers. This implicitly ends the stream.
   * @param trailers supplies the trailers to encode.
   */
  virtual void encodeTrailers(const ResponseTrailerMap& trailers) PURE;

  /**
   * Indicates whether invalid HTTP messaging should be handled with a stream error or a connection
   * error.
   */
  virtual bool streamErrorOnInvalidHttpMessage() const PURE;
};

/**
 * Decodes an HTTP stream. These are callbacks fired into a sink. This interface contains methods
 * common to both the request and response path.
 * 解码一个HTTP stream，这个方法包含了对于request和response的公共路径
 * TODO(mattklein123): Consider removing the StreamDecoder interface entirely and just duplicating
 * the methods in both the request/response path for simplicity.
 */
class StreamDecoder {
public:
  virtual ~StreamDecoder() = default;

  /**
   * Called with a decoded data frame.
   * @param data supplies the decoded data.
   * @param end_stream supplies whether this is the last data frame.
   */
  virtual void decodeData(Buffer::Instance& data, bool end_stream) PURE;

  /**
   * Called with decoded METADATA.
   * 用decoded METADATA进行调用
   * @param decoded METADATA.
   */
  virtual void decodeMetadata(MetadataMapPtr&& metadata_map) PURE;
};

/**
 * Stream decoder used for receiving a request (client to server). Virtual inheritance is required
 * due to a parallel implementation split between the shared base class and the derived class.
 * 用于接收一个请求的Stream decoder（client到server）
 */
class RequestDecoder : public virtual StreamDecoder {
public:
  /**
   * Called with decoded headers, optionally indicating end of stream.
   * @param headers supplies the decoded headers map.
   * @param end_stream supplies whether this is a header only request.
   */
  virtual void decodeHeaders(RequestHeaderMapPtr&& headers, bool end_stream) PURE;

  /**
   * Called with a decoded trailers frame. This implicitly ends the stream.
   * @param trailers supplies the decoded trailers.
   */
  virtual void decodeTrailers(RequestTrailerMapPtr&& trailers) PURE;

  /**
   * Called if the codec needs to send a protocol error.
   * @param code supplies the HTTP error code to send.
   * @param body supplies an optional body to send with the local reply.
   * @param modify_headers supplies a way to edit headers before they are sent downstream.
   * @参数modify_headers提供了一个方法用于编辑headers，当它们被发往downstream之前
   * @param grpc_status an optional gRPC status for gRPC requests
   * @param details details about the source of the error, for debug purposes
   */
  virtual void sendLocalReply(Code code, absl::string_view body,
                              const std::function<void(ResponseHeaderMap& headers)>& modify_headers,
                              const absl::optional<Grpc::Status::GrpcStatus> grpc_status,
                              absl::string_view details) PURE;

  /**
   * @return StreamInfo::StreamInfo& the stream_info for this stream.
   * @返回这个stream的stream_info
   */
  virtual StreamInfo::StreamInfo& streamInfo() PURE;
};

/**
 * Stream decoder used for receiving a response (server to client). Virtual inheritance is required
 * due to a parallel implementation split between the shared base class and the derived class.
 * Stream decoder用于接收一个response
 */
class ResponseDecoder : public virtual StreamDecoder {
public:
  /**
   * Called with decoded 1xx headers.
   * Currently 100-Continue, 102-Processing, and 103-Early-Data headers are supported.
   * @param headers supplies the decoded 1xx headers map.
   */
  virtual void decode1xxHeaders(ResponseHeaderMapPtr&& headers) PURE;

  /**
   * Called with decoded headers, optionally indicating end of stream.
   * @param headers supplies the decoded headers map.
   * @param end_stream supplies whether this is a header only response.
   */
  virtual void decodeHeaders(ResponseHeaderMapPtr&& headers, bool end_stream) PURE;

  /**
   * Called with a decoded trailers frame. This implicitly ends the stream.
   * @param trailers supplies the decoded trailers.
   */
  virtual void decodeTrailers(ResponseTrailerMapPtr&& trailers) PURE;

  /**
   * Dump the response decoder to the specified ostream.
   * 将response decoder dump到特定的ostream
   *
   * @param os the ostream to dump state to
   * @param indent_level the depth, for pretty-printing.
   *
   * This function is called on Envoy fatal errors so should avoid memory allocation.
   */
  virtual void dumpState(std::ostream& os, int indent_level = 0) const PURE;
};

/**
 * Callbacks that fire against a stream.
 * 在一个stream中触发的callbacks
 */
class StreamCallbacks {
public:
  virtual ~StreamCallbacks() = default;

  /**
   * Fires when a stream has been remote reset.
   * 当一个stream被remote关闭的时候触发
   * @param reason supplies the reset reason.
   * @参数reason提供了重置的原因
   * @param transport_failure_reason supplies underlying transport failure reason.
   * @参数transport_failure_reason提供了底层transport failure的原因
   */
  virtual void onResetStream(StreamResetReason reason,
                             absl::string_view transport_failure_reason) PURE;

  /**
   * Fires when a stream, or the connection the stream is sending to, goes over its high watermark.
   */
  virtual void onAboveWriteBufferHighWatermark() PURE;

  /**
   * Fires when a stream, or the connection the stream is sending to, goes from over its high
   * watermark to under its low watermark.
   */
  virtual void onBelowWriteBufferLowWatermark() PURE;
};

/**
 * An HTTP stream (request, response, and push).
 * 一个HTTP stream（request, response, 以及push）
 */
class Stream : public StreamResetHandler {
public:
  /**
   * Add stream callbacks.
   * @param callbacks supplies the callbacks to fire on stream events.
   * @参数callbacks提供了在stream events发生时的回调函数
   */
  virtual void addCallbacks(StreamCallbacks& callbacks) PURE;

  /**
   * Remove stream callbacks.
   * @param callbacks supplies the callbacks to remove.
   */
  virtual void removeCallbacks(StreamCallbacks& callbacks) PURE;

  /**
   * Enable/disable further data from this stream.
   * Cessation of data may not be immediate. For example, for HTTP/2 this may stop further flow
   * control window updates which will result in the peer eventually stopping sending data.
   * 使能/关闭对于这个stream的后续数据的读取
   * 数据的停止可能不是立即的，例如，对于HTTP/2，它可能停止后续的流量控制的window udpate，这会导致对端最终
   * 停止发送数据
   * @param disable informs if reads should be disabled (true) or re-enabled (false).
   *
   * Note that this function reference counts calls. For example
   * readDisable(true);  // Disables data
   * readDisable(true);  // Notes the stream is blocked by two sources
   * readDisable(false);  // Notes the stream is blocked by one source
   * readDisable(false);  // Marks the stream as unblocked, so resumes reading.
   */
  virtual void readDisable(bool disable) PURE;

  /**
   * Return the number of bytes this stream is allowed to buffer, or 0 if there is no limit
   * configured.
   * 返回这个stream允许缓存的字节数，或者0，如果没有配置的limit
   * @return uint32_t the stream's configured buffer limits.
   */
  virtual uint32_t bufferLimit() PURE;

  /**
   * @return string_view optionally return the reason behind codec level errors.
   * @可选地返回string_view类型，即codec级别错误的背后的原因
   *
   * This information is communicated via direct accessor rather than passed with the
   * CodecProtocolException so that the error can be associated only with the problematic stream and
   * not associated with every stream on the connection.
   * 这个信息直接和direct accessor进行交互，而不是传递给CodecProtocolException，这样错误就能和有问题的stream
   * 关联，而不是和连接中的每一个stream关联
   */
  virtual absl::string_view responseDetails() { return ""; }

  /**
   * @return const Address::InstanceConstSharedPtr& the local address of the connection associated
   * with the stream.
   */
  virtual const Network::Address::InstanceConstSharedPtr& connectionLocalAddress() PURE;

  /**
   * Set the flush timeout for the stream. At the codec level this is used to bound the amount of
   * time the codec will wait to flush body data pending open stream window. It does *not* count
   * small window updates as satisfying the idle timeout as this is a potential DoS vector.
   */
  virtual void setFlushTimeout(std::chrono::milliseconds timeout) PURE;

  /**
   * Sets the account for this stream, propagating it to all of its buffers.
   * 为这个stream设置account，传递到它所有的buffer
   * @param the account to assign this stream.
   */
  virtual void setAccount(Buffer::BufferMemoryAccountSharedPtr account) PURE;

  /**
   * Get the bytes meter for this stream.
   */
  virtual const StreamInfo::BytesMeterSharedPtr& bytesMeter() PURE;
};

/**
 * A class for sharing what HTTP/2 SETTINGS were received from the peer.
 */
class ReceivedSettings {
public:
  virtual ~ReceivedSettings() = default;

  /**
   * @return value of SETTINGS_MAX_CONCURRENT_STREAMS, or absl::nullopt if it was not present.
   */
  virtual const absl::optional<uint32_t>& maxConcurrentStreams() const PURE;
};

/**
 * Connection level callbacks.
 */
class ConnectionCallbacks {
public:
  virtual ~ConnectionCallbacks() = default;

  /**
   * Fires when the remote indicates "go away." No new streams should be created.
   * 当远端发送一个"go away"的时候被触发，新的streams不应该被创建
   */
  virtual void onGoAway(GoAwayErrorCode error_code) PURE;

  /**
   * Fires when the peer settings frame is received from the peer.
   * 当从对端收到settings frame的时候触发
   * This may occur multiple times across the lifetime of the connection.
   * 这可能在连接的生命周期内会发生很多次
   * @param ReceivedSettings the settings received from the peer.
   * @参数ReceivedSettings是从对端收到的settings
   */
  virtual void onSettings(ReceivedSettings& settings) { UNREFERENCED_PARAMETER(settings); }

  /**
   * Fires when the MAX_STREAMS frame is received from the peer.
   * 当从对端收到MAX_STREAMS frame的时候触发
   * This is an HTTP/3 frame, indicating the new maximum stream ID which can be opened.
   * 这是一个HTTP/3的frame，表示可以打开的新的最大的stream ID
   * This may occur multiple times across the lifetime of an HTTP/3 connection.
   * 这可能在一个HTTP/3连接的生命周期中会发生多次
   * @param num_streams the number of streams now allowed to be opened.
   * @参数num_streams表明现在允许打开的streams的数目
   */
  virtual void onMaxStreamsChanged(uint32_t num_streams) { UNREFERENCED_PARAMETER(num_streams); }
};

/**
 * HTTP/1.* Codec settings
 */
struct Http1Settings {
  // Enable codec to parse absolute URIs. This enables forward/explicit proxy support for non TLS
  // traffic
  bool allow_absolute_url_{false};
  // Allow HTTP/1.0 from downstream.
  bool accept_http_10_{false};
  // Set a default host if no Host: header is present for HTTP/1.0 requests.`
  std::string default_host_for_http_10_;
  // Encode trailers in Http. By default the HTTP/1 codec drops proxied trailers.
  // Note that this only happens when Envoy is chunk encoding which occurs when:
  //  - The request is HTTP/1.1
  //  - Is neither a HEAD only request nor a HTTP Upgrade
  //  - Not a HEAD request
  bool enable_trailers_{false};
  // Allows Envoy to process requests/responses with both `Content-Length` and `Transfer-Encoding`
  // headers set. By default such messages are rejected, but if option is enabled - Envoy will
  // remove Content-Length header and process message.
  bool allow_chunked_length_{false};

  enum class HeaderKeyFormat {
    // By default no formatting is performed, presenting all headers in lowercase (as Envoy
    // internals normalize everything to lowercase.)
    Default,
    // Performs proper casing of header keys: the first and all alpha characters following a
    // non-alphanumeric character is capitalized.
    ProperCase,
    // A stateful formatter extension has been configured.
    StatefulFormatter,
  };

  // How header keys should be formatted when serializing HTTP/1.1 headers.
  HeaderKeyFormat header_key_format_{HeaderKeyFormat::Default};

  // Non-null IFF header_key_format_ is configured to StatefulFormatter.
  StatefulHeaderKeyFormatterFactorySharedPtr stateful_header_key_formatter_;

  // Behaviour on invalid HTTP messaging:
  // - if true, the HTTP/1.1 connection is left open (where possible)
  // - if false, the HTTP/1.1 connection is terminated
  bool stream_error_on_invalid_http_message_{false};

  // True if this is an edge Envoy (using downstream address, no trusted hops)
  // and https:// URLs should be rejected over unencrypted connections.
  bool validate_scheme_{false};
};

/**
 * A connection (client or server) that owns multiple streams.
 * 一个拥有多个streams的连接（客户端或者服务端）
 */
class Connection {
public:
  virtual ~Connection() = default;

  /**
   * Dispatch incoming connection data.
   * 分发到来的连接数据
   * @param data supplies the data to dispatch. The codec will drain as many bytes as it processes.
   * @参数data提供了数据用于分发，codec会排干尽量多的数据并进行处理
   * @return Status indicating the status of the codec. Holds any errors encountered while
   * processing the incoming data.
   * @返回Status表示codec的状态，保存任何在处理数据中遇到的错误
   */
  virtual Status dispatch(Buffer::Instance& data) PURE;

  /**
   * Indicate "go away" to the remote. No new streams can be created beyond this point.
   * 向远端表示"go away"，在这之后没有新的streams能够创建
   */
  virtual void goAway() PURE;

  /**
   * @return the protocol backing the connection. This can change if for example an HTTP/1.1
   *         connection gets an HTTP/1.0 request on it.
   * @返回连接背后的协议，这会发生改变，例如一个HTTP/1.1连接上获取了一个HTTP/1.0的请求
   */
  virtual Protocol protocol() PURE;

  /**
   * Indicate a "shutdown notice" to the remote. This is a hint that the remote should not send
   * any new streams, but if streams do arrive that will not be reset.
   * 向远端表明"shutdown notice"，这是一个暗示，表明远端不应该发送任何新的streams，但是如果真的来了streams
   * 也不会被重置
   */
  virtual void shutdownNotice() PURE;

  /**
   * @return bool whether the codec has data that it wants to write but cannot due to protocol
   *              reasons (e.g, needing window updates).
   * @返回布尔值，表示codec是否有数据想写入，但是不能，因为协议的原因，例如需要窗口的更新
   */
  virtual bool wantsToWrite() PURE;

  /**
   * Called when the underlying Network::Connection goes over its high watermark.
   */
  virtual void onUnderlyingConnectionAboveWriteBufferHighWatermark() PURE;

  /**
   * Called when the underlying Network::Connection goes from over its high watermark to under its
   * low watermark.
   */
  virtual void onUnderlyingConnectionBelowWriteBufferLowWatermark() PURE;
};

/**
 * Callbacks for downstream connection watermark limits.
 */
class DownstreamWatermarkCallbacks {
public:
  virtual ~DownstreamWatermarkCallbacks() = default;

  /**
   * Called when the downstream connection or stream goes over its high watermark. Note that this
   * may be called separately for both the stream going over and the connection going over. It
   * is the responsibility of the DownstreamWatermarkCallbacks implementation to handle unwinding
   * multiple high and low watermark calls.
   */
  virtual void onAboveWriteBufferHighWatermark() PURE;

  /**
   * Called when the downstream connection or stream goes from over its high watermark to under its
   * low watermark. As with onAboveWriteBufferHighWatermark above, this may be called independently
   * when both the stream and the connection go under the low watermark limit, and the callee must
   * ensure that the flow of data does not resume until all callers which were above their high
   * watermarks have gone below.
   */
  virtual void onBelowWriteBufferLowWatermark() PURE;
};

/**
 * Callbacks for server connections.
 * server连接的回调函数
 */
class ServerConnectionCallbacks : public virtual ConnectionCallbacks {
public:
  /**
   * Invoked when a new request stream is initiated by the remote.
   * 当一个新的request stream被远程初始化的时候调用
   * @param response_encoder supplies the encoder to use for creating the response. The request and
   *                         response are backed by the same Stream object.
   * @参数response_encoder提供了encoder用于创建response，request和response背后都是同一个Stream对象
   * @param is_internally_created indicates if this stream was originated by a
   *   client, or was created by Envoy, by example as part of an internal redirect.
   * @return RequestDecoder& supplies the decoder callbacks to fire into for stream decoding
   *   events.
   * @返回的RequestDecoder&提供了decoder的回调函数用于触发，对于stream的解码事件
   */
  virtual RequestDecoder& newStream(ResponseEncoder& response_encoder,
                                    bool is_internally_created = false) PURE;
};

/**
 * A server side HTTP connection.
 * 一个server端的HTTP连接，仅仅只是继承，没有方法的扩展
 */
class ServerConnection : public virtual Connection {};
using ServerConnectionPtr = std::unique_ptr<ServerConnection>;

/**
 * A client side HTTP connection.
 * 一个客户端的HTTP连接
 */
class ClientConnection : public virtual Connection {
public:
  /**
   * Create a new outgoing request stream.
   * 创建一个发往外部的request stream
   * @param response_decoder supplies the decoder callbacks to fire response events into.
   * @参数response_decoder提供了收到response events时的解码回调函数
   * @return RequestEncoder& supplies the encoder to write the request into.
   * @返回的RequestEncoder&提供了写入请求的encoder
   */
  virtual RequestEncoder& newStream(ResponseDecoder& response_decoder) PURE;
};

using ClientConnectionPtr = std::unique_ptr<ClientConnection>;

} // namespace Http
} // namespace Envoy
