package bus

import (
	"context"
	"io"
	"sync"
	"time"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/compression"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/proto/core/rpc"
	"go.ytsaurus.tech/yt/go/yterrors"
)

// ResponseStream reads attachments that the server streams in response to a request.
type ResponseStream struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error

	conn      *ClientConn
	reqHeader *rpc.TRequestHeader

	ready chan struct{}

	// mu guards the following fields.
	mu                 sync.Mutex
	window             map[int32][][]byte
	nextSequenceNumber int32
	queue              [][]byte

	readPosition int64
	closed       bool
}

// NewResponseStream runs invoke in the background and returns the stream of its response attachments.
//
// Invoke must pass opt to ClientConn.Send and return the result of that call.
// Unless ctx has a deadline, the request times out in defaultTotalStreamingTimeout.
func NewResponseStream(ctx context.Context, invoke func(ctx context.Context, opt SendOption) error) *ResponseStream {
	_, hasDeadline := ctx.Deadline()
	ctx, cancel := context.WithCancel(ctx)
	s := &ResponseStream{
		cancel: cancel,
		done:   make(chan struct{}),
		ready:  make(chan struct{}, 1),
		window: make(map[int32][][]byte),
	}

	go func() {
		defer close(s.done)
		defer cancel()

		s.err = invoke(ctx, SendOptionBeforeFunc(func(req *clientReq) {
			req.stream = s

			if !hasDeadline {
				req.reqHeader.Timeout = ptr.Int64(durationToMicroseconds(defaultTotalStreamingTimeout))
			}

			stallTimeout := ptr.Int64(durationToMicroseconds(heavyReadStallTimeout))
			req.reqHeader.ServerAttachmentsStreamingParameters = &rpc.TStreamingParameters{
				WindowSize:   ptr.Int64(streamingWindowSize),
				ReadTimeout:  stallTimeout,
				WriteTimeout: stallTimeout,
			}
		}))
	}()

	return s
}

// Next returns the next attachment.
//
// It returns io.EOF once the server has closed the stream and the request has succeeded.
func (s *ResponseStream) Next() ([]byte, error) {
	timer := time.NewTimer(heavyReadStallTimeout)
	defer timer.Stop()

	for {
		select {
		case <-s.done:
			switch {
			case s.err != nil:
				return nil, s.err
			case !s.closed:
				return nil, io.ErrUnexpectedEOF
			}
			return nil, io.EOF
		default:
		}

		if attachment, ok := s.pop(); ok {
			if attachment != nil {
				return compression.NewCodec(compression.CodecID(s.reqHeader.GetResponseCodec())).Decompress(attachment)
			}
			s.closed = true
		}

		select {
		case <-s.ready:
		case <-s.done:
		case <-timer.C:
			s.cancel()
			<-s.done
			return nil, yterrors.Err(yterrors.CodeTimeout, "Attachments stream read timed out",
				yterrors.Attr("timeout", heavyReadStallTimeout.Milliseconds()),
				yterrors.Attr("request_id", misc.NewGUIDFromProto(s.reqHeader.GetRequestId()).String()))
		}
	}
}

// Close cancels the request unless it has already finished.
func (s *ResponseStream) Close() {
	s.cancel()
	<-s.done
}

func (s *ResponseStream) push(sequenceNumber int32, attachments [][]byte) {
	s.mu.Lock()
	s.window[sequenceNumber] = attachments
	for {
		attachments, ok := s.window[s.nextSequenceNumber]
		if !ok {
			break
		}
		delete(s.window, s.nextSequenceNumber)
		s.nextSequenceNumber++
		s.queue = append(s.queue, attachments...)
	}
	s.mu.Unlock()

	select {
	case s.ready <- struct{}{}:
	default:
	}
}

func (s *ResponseStream) pop() ([]byte, bool) {
	s.mu.Lock()
	if s.closed || len(s.queue) == 0 {
		s.mu.Unlock()
		return nil, false
	}
	attachment := s.queue[0]
	s.queue[0] = nil
	s.queue = s.queue[1:]
	s.mu.Unlock()

	// The server counts the compressed size of an attachment, and a null or an empty attachment as one byte.
	s.readPosition += max(int64(len(attachment)), 1)

	select {
	case s.conn.feedbackQueue <- &rpc.TStreamingFeedbackHeader{
		RequestId:    s.reqHeader.RequestId,
		Service:      s.reqHeader.Service,
		Method:       s.reqHeader.Method,
		RealmId:      s.reqHeader.RealmId,
		ReadPosition: ptr.Int64(s.readPosition),
	}:
	case <-s.conn.stop:
	}

	return attachment, true
}
