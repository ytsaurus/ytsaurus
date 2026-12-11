package retry

import (
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/yterrors"
)

const codeBalancerServiceUnavailable yterrors.ErrorCode = 1_000_000

const (
	defaultRetryBackoff    = 3 * time.Second
	chunkErrorRetryBackoff = 60 * time.Second
	rateLimitRetryBackoff  = 60 * time.Second
)

func hasRetriableCode(err error) bool {
	var ytErr *yterrors.Error
	if !errors.As(err, &ytErr) {
		return false
	}

	codes := yterrors.GetErrorCodes(ytErr)
	for code := range codes {
		switch code {
		case yterrors.CodeCanceled,
			yterrors.CodeTimeout,
			yterrors.CodeTransportError,
			yterrors.CodeUnavailable,
			yterrors.CodeRPCRequestQueueSizeLimitExceeded,
			yterrors.CodeMemoryPressure,
			yterrors.CodeTransientFailure,
			yterrors.CodeMasterDisconnected,
			yterrors.CodeRequestQueueSizeLimitExceeded,
			yterrors.CodeRetriableArchiveError:
			return true
		}
	}
	return isRetriableChunkError(codes)
}

// IsRetriableError reports whether a request that is safe to repeat can be retried after err; the caller checks proxy bans first.
func IsRetriableError(err error) bool {
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		var lookupErr *net.DNSError
		if errors.As(err, &lookupErr) && lookupErr.IsNotFound {
			return false
		}
		if tcp, ok := opErr.Addr.(*net.TCPAddr); ok && tcp.IP.IsLoopback() {
			return false
		}
		return true
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}

	return IsRetriableHTTPResponseError(err)
}

// IsRetriableHTTPResponseError reports whether an HTTP response error is retriable.
func IsRetriableHTTPResponseError(err error) bool {
	if yterrors.ContainsErrorCode(err, codeBalancerServiceUnavailable) || hasRetriableCode(err) {
		return true
	}

	var httpErr *yterrors.HTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.StatusCode {
		case http.StatusTooManyRequests,
			http.StatusInternalServerError,
			http.StatusBadGateway,
			http.StatusServiceUnavailable,
			http.StatusGatewayTimeout:
			return true
		}
	}

	return false
}

// IsProxyBannedError reports whether err says that the proxy is banned.
func IsProxyBannedError(err error) bool {
	// COMPAT(babenko): drop ProxyBanned in favor of PeerBanned.
	if yterrors.ContainsErrorCode(err, yterrors.CodeProxyBanned) ||
		yterrors.ContainsErrorCode(err, yterrors.CodePeerBanned) {
		return true
	}

	var ytErr *yterrors.Error
	return errors.As(err, &ytErr) && ytErr.Message == "Proxy is banned"
}

// IsRetriableRPCError reports whether an RPC error is retriable.
func IsRetriableRPCError(err error) bool {
	if hasRetriableCode(err) {
		return true
	}

	var ytErr *yterrors.Error
	if !errors.As(err, &ytErr) {
		return false
	}

	switch ytErr.Code {
	case yterrors.CodeProtocolError,
		yterrors.CodeNoSuchService,
		yterrors.CodeNoSuchMethod,
		yterrors.CodeNoSuchRealm,
		yterrors.CodeSslError:
		return true
	}

	return false
}

// IsRetriableChunkError reports whether err is a retriable chunk error.
func IsRetriableChunkError(err error) bool {
	return isRetriableChunkError(yterrors.GetErrorCodes(err))
}

// IsMutationResultUnknown reports whether a mutation may have been applied despite err.
func IsMutationResultUnknown(err error) bool {
	var httpErr *yterrors.HTTPError
	if errors.As(err, &httpErr) && (httpErr.StatusCode == http.StatusBadGateway || httpErr.StatusCode == http.StatusGatewayTimeout) {
		return true
	}

	var ytErr *yterrors.Error
	if !errors.As(err, &ytErr) {
		return true
	}

	return yterrors.ContainsErrorCode(err, yterrors.CodeTransportError) ||
		yterrors.ContainsErrorCode(err, yterrors.CodeTimeout) ||
		yterrors.ContainsErrorCode(err, yterrors.CodeUnavailable) ||
		yterrors.ContainsErrorCode(err, codeBalancerServiceUnavailable)
}

// TryGetReadBackoffDuration is TryGetBackoffDuration for reads, where a stream cut by EOF and a banned proxy are retriable too.
func TryGetReadBackoffDuration(err error) *time.Duration {
	if d := TryGetBackoffDuration(err); d != nil {
		return d
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || IsProxyBannedError(err) {
		return ptr.T(defaultRetryBackoff)
	}
	return nil
}

// TryGetBackoffDuration returns how long to wait before retrying a request after err, or nil if err is not retriable.
func TryGetBackoffDuration(err error) *time.Duration {
	var httpErr *yterrors.HTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.StatusCode {
		case http.StatusTooManyRequests:
			return ptr.T(rateLimitRetryBackoff)
		case http.StatusInternalServerError, http.StatusServiceUnavailable:
			return ptr.T(defaultRetryBackoff)
		}
	}

	errorCodes := yterrors.GetErrorCodes(err)

	if _, ok := errorCodes[yterrors.CodeRequestQueueSizeLimitExceeded]; ok {
		return ptr.T(rateLimitRetryBackoff)
	}
	if _, ok := errorCodes[yterrors.CodeRPCRequestQueueSizeLimitExceeded]; ok {
		return ptr.T(rateLimitRetryBackoff)
	}

	if IsRetriableChunkError(err) {
		return ptr.T(chunkErrorRetryBackoff)
	}

	if IsRetriableHTTPResponseError(err) {
		return ptr.T(defaultRetryBackoff)
	}

	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		var lookupErr *net.DNSError
		if errors.As(err, &lookupErr) && lookupErr.IsNotFound {
			return nil
		}

		if tcp, ok := opErr.Addr.(*net.TCPAddr); ok && tcp.IP.IsLoopback() {
			return nil
		}

		return ptr.T(defaultRetryBackoff)
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return ptr.T(defaultRetryBackoff)
	}

	return nil
}

func isRetriableChunkError(codes map[yterrors.ErrorCode]struct{}) bool {
	hasChunkError := false
	for code := range codes {
		switch code {
		case yterrors.CodeSessionAlreadyExists,
			yterrors.CodeChunkAlreadyExists,
			yterrors.CodeWindowError,
			yterrors.CodeBlockContentMismatch,
			yterrors.CodeInvalidBlockChecksum,
			yterrors.CodeMalformedReadRequest,
			yterrors.CodeMissingExtension,
			yterrors.CodeNoSuchBlock,
			yterrors.CodeNoSuchChunk,
			yterrors.CodeNoSuchChunkList,
			yterrors.CodeNoSuchChunkTree,
			yterrors.CodeNoSuchChunkView,
			yterrors.CodeNoSuchMedium:
			return false
		}
		if code >= 700 && code < 800 {
			hasChunkError = true
		}
	}
	return hasChunkError
}
