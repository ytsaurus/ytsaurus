package bus

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/bus/tcptest"
	"go.ytsaurus.tech/yt/go/compression"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/proto/core/rpc"
	testservice "go.ytsaurus.tech/yt/go/proto/core/rpc/unittests"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type TestFeature int32

const (
	TestFeatureCool  TestFeature = 0
	TestFeatureGreat TestFeature = 1
)

func (f TestFeature) String() string {
	switch f {
	case TestFeatureCool:
		return "Cool"
	case TestFeatureGreat:
		return "Great"
	}
	return ""
}

func TestClient_Stop(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	t.Run("StopWithoutActiveRequests", func(t *testing.T) {
		conn := NewClient(context.Background(), addr)

		conn.Close()
		<-conn.Done()
		require.Error(t, conn.Err())
	})

	t.Run("StopWithActiveRequests", func(t *testing.T) {
		ctx := context.Background()

		conn := NewClient(ctx, addr)

		time.AfterFunc(time.Millisecond*500, func() {
			conn.Close()
		})

		req := &testservice.TReqSlowCall{}
		var rsp testservice.TRspSlowCall
		err := conn.Send(ctx, "TestService", "SlowCall", req, &rsp)
		require.Error(t, err)

		<-conn.Done()
		require.Error(t, conn.Err())
	})

	t.Run("NoMoreRequestsAfterStop", func(t *testing.T) {
		ctx := context.Background()

		conn := NewClient(context.Background(), addr)

		conn.Close()
		<-conn.Done()

		req := &testservice.TReqSlowCall{}
		var rsp testservice.TRspSlowCall
		err := conn.Send(ctx, "TestService", "SlowCall", req, &rsp)
		require.Error(t, err)
	})
}

func TestClient_errors(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	c := NewTestServiceClient(addr)
	defer func() {
		c.Close()
		<-c.conn.Done()
	}()

	t.Run("OK", func(t *testing.T) {
		req := &testservice.TReqDoNothing{}

		_, err := c.DoNothing(context.Background(), req)
		require.NoError(t, err)
	})

	t.Run("Ack", func(t *testing.T) {
		ctx := context.Background()

		req := &testservice.TReqDoNothing{}

		_, err := c.DoNothing(ctx, req, SendOptionAfterFunc(func(req *clientReq) {
			require.Equal(t, 15*time.Second, *req.acknowledgementTimeout)
			require.True(t, req.acked.Load())
		}))
		require.NoError(t, err)
	})

	t.Run("NoAck", func(t *testing.T) {
		ctx := context.Background()

		req := &testservice.TReqDoNothing{}

		_, err := c.DoNothing(ctx, req, WithoutRequestAcknowledgement(), SendOptionAfterFunc(func(req *clientReq) {
			require.False(t, req.acked.Load())
		}))
		require.NoError(t, err)
	})

	t.Run("AckTimeout", func(t *testing.T) {
		ctx := context.Background()

		req := &testservice.TReqSlowCall{}
		_, err := c.SlowCall(ctx, req, WithAckTimeout(time.Nanosecond))
		require.Error(t, err)
	})

	t.Run("DialError", func(t *testing.T) {
		addr, err := tcptest.GetFreeAddr()
		require.NoError(t, err)

		c := NewTestServiceClient(addr)
		<-c.conn.Done()
		require.Error(t, c.conn.Err())
	})

	t.Run("NoService", func(t *testing.T) {
		ctx := context.Background()

		req := &testservice.TReqDoNothing{}
		var rsp testservice.TRspDoNothing

		err := c.conn.Send(ctx, "NonExistingService", "DoNothing", req, &rsp)
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchService))
	})

	t.Run("NoMethod", func(t *testing.T) {
		ctx := context.Background()

		req := &testservice.TReqDoNothing{}
		var rsp testservice.TRspDoNothing

		err := c.conn.Send(ctx, "TestService", "NonExistingMethod", req, &rsp)
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchMethod))
	})

	t.Run("ClientTimeout", func(t *testing.T) {
		ctx := context.Background()

		largeTimeout := 2000 * time.Millisecond
		smallTimeout := 500 * time.Millisecond

		{
			req := &testservice.TReqSlowCall{}
			_, err := c.SlowCall(ctx, req, WithRequestTimeout(largeTimeout))
			require.NoError(t, err)
		}

		{
			req := &testservice.TReqSlowCall{}
			_, err := c.SlowCall(ctx, req, WithRequestTimeout(smallTimeout))
			require.Error(t, err)
			require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeTimeout))
		}
	})

	t.Run("ContextTimeout", func(t *testing.T) {
		const smallTimeout = 500 * time.Millisecond

		ctx, cancel := context.WithTimeout(context.Background(), smallTimeout)
		defer cancel()

		req := &testservice.TReqSlowCall{}
		_, err := c.SlowCall(ctx, req)
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeTimeout))
	})

	t.Run("ClientCancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		time.AfterFunc(time.Millisecond*500, func() {
			cancel()
		})

		req := &testservice.TReqSlowCanceledCall{}
		_, err := c.SlowCanceledCall(ctx, req)
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeCanceled), err)
	})

	t.Run("NoReply", func(t *testing.T) {
		req := &testservice.TReqNoReply{}
		_, err := c.NoReply(context.Background(), req)
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeUnavailable), err)
	})

	t.Run("CustomErrorMessage", func(t *testing.T) {
		req := &testservice.TReqCustomMessageError{}
		_, err := c.CustomMessageError(context.Background(), req)
		require.Error(t, err)
		yterror, ok := err.(*yterrors.Error)
		require.True(t, ok)
		require.Contains(t, yterror.Message, "Some Error")
	})

	t.Run("ProtocolVersionMismatch", func(t *testing.T) {
		req := &testservice.TReqSomeCall{A: ptr.Int32(42)}
		_, err := c.SomeCall(context.Background(), req, WithProtocolVersionMajor(42))
		require.Error(t, err)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeProtocolError), err)
	})

	t.Run("InvalidRequestCodec", func(t *testing.T) {
		req := &testservice.TReqPassCall{}
		_, err := c.PassCall(context.Background(), req, WithRequestCodec(-42))
		require.Error(t, err)
	})

	t.Run("InvalidResponseCodec", func(t *testing.T) {
		req := &testservice.TReqPassCall{}
		_, err := c.PassCall(context.Background(), req, WithResponseCodec(-42))
		require.Error(t, err)
	})
}

func TestClient_features(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	t.Run("RequiredServerFeatureSupported", func(t *testing.T) {
		c := NewTestServiceClient(addr)
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		req := &testservice.TReqPassCall{}
		_, err := c.PassCall(context.Background(), req,
			WithUser("test-user"),
			WithRequiredServerFeatureIDs(int32(TestFeatureGreat)))

		require.NoError(t, err)
	})

	t.Run("RequiredServerFeatureNotSupported", func(t *testing.T) {
		c := NewTestServiceClient(addr, WithFeatureIDFormatter(func(i int32) string {
			return TestFeature(i).String()
		}))
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		req := &testservice.TReqPassCall{}
		_, err := c.PassCall(context.Background(), req,
			WithUser("test-user"),
			WithRequiredServerFeatureIDs(int32(TestFeatureCool)))

		require.Error(t, err)
		yterror, ok := err.(*yterrors.Error)
		require.True(t, ok)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeUnsupportedServerFeature), err)
		require.Equal(t, int64(TestFeatureCool), yterror.Attributes[string(AttributeKeyFeatureID)])
		require.Equal(t, TestFeatureCool.String(), yterror.Attributes[string(AttributeKeyFeatureName)], yterror.Attributes)
	})

	t.Run("RequiredClientFeatureSupported", func(t *testing.T) {
		c := NewTestServiceClient(addr)
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		req := &testservice.TReqRequireCoolFeature{}
		_, err := c.RequireCoolFeature(context.Background(), req, WithDeclaredClientFeatureIDs(int32(TestFeatureCool)))
		require.NoError(t, err)
	})

	t.Run("RequiredClientFeatureNotSupported", func(t *testing.T) {
		c := NewTestServiceClient(addr, WithFeatureIDFormatter(func(i int32) string {
			return TestFeature(i).String()
		}))
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		req := &testservice.TReqRequireCoolFeature{}
		_, err := c.RequireCoolFeature(context.Background(), req, WithDeclaredClientFeatureIDs(int32(TestFeatureGreat)))

		require.Error(t, err)
		yterror, ok := err.(*yterrors.Error)
		require.True(t, ok)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeUnsupportedClientFeature), err)
		require.Equal(t, int64(TestFeatureCool), yterror.Attributes[string(AttributeKeyFeatureID)])
		require.Equal(t, TestFeatureCool.String(), yterror.Attributes[string(AttributeKeyFeatureName)], yterror.Attributes)
	})
}

func TestTestService(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	c := NewTestServiceClient(addr)
	defer func() {
		c.Close()
		<-c.conn.Done()
	}()

	t.Run("Send", func(t *testing.T) {
		req := &testservice.TReqSomeCall{A: ptr.Int32(42)}

		rsp, err := c.SomeCall(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, int32(142), *rsp.B)
	})

	t.Run("UserTag", func(t *testing.T) {
		req := &testservice.TReqPassCall{}

		rsp, err := c.PassCall(context.Background(), req,
			WithUser("test-user"),
			WithUserTag("test-user-tag"))

		require.NoError(t, err)
		require.Equal(t, "test-user", *rsp.User)
		require.Equal(t, "test-user-tag", *rsp.UserTag)
	})

	t.Run("SendSimple", func(t *testing.T) {
		req := &testservice.TReqPassCall{}

		mutationID := misc.NewProtoFromGUID(guid.New())
		rsp, err := c.PassCall(context.Background(), req,
			WithUser("test-user"),
			SendOptionBeforeFunc(func(req *clientReq) {
				req.reqHeader.MutationId = mutationID
				req.reqHeader.Retry = ptr.Bool(true)
			}))

		require.NoError(t, err)
		require.Equal(t, "test-user", *rsp.User)
		require.Nil(t, rsp.UserTag)
		require.Equal(t, mutationID.String(), rsp.MutationId.String())
		require.True(t, *rsp.Retry)
	})

	t.Run("ManyAsyncRequests", func(t *testing.T) {
		wg := sync.WaitGroup{}

		for i := 0; i < 1000; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()

				req := &testservice.TReqSomeCall{A: ptr.Int32(int32(i))}
				rsp, err := c.SomeCall(context.Background(), req)

				require.NoError(t, err)
				require.Equal(t, int32(i+100), *rsp.B)
			}(i)
		}

		wg.Wait()
	})

	t.Run("RegularAttachments", func(t *testing.T) {
		req := &testservice.TReqRegularAttachments{}

		_, err := c.RegularAttachments(context.Background(), req,
			WithAttachmentStrings("Hello", "from", "TTestProxy"),
			SendOptionAfterFunc(func(req *clientReq) {
				require.Len(t, req.rspAttachments, 3)
				require.Equal(t, []byte("Hello_"), req.rspAttachments[0])
				require.Equal(t, []byte("from_"), req.rspAttachments[1])
				require.Equal(t, []byte("TTestProxy_"), req.rspAttachments[2])
			}))

		require.NoError(t, err)
	})

	t.Run("NullAndEmptyAttachments", func(t *testing.T) {
		req := &testservice.TReqNullAndEmptyAttachments{}

		_, err := c.NullAndEmptyAttachments(context.Background(), req,
			WithAttachments(nil, []byte{}),
			SendOptionAfterFunc(func(req *clientReq) {
				require.Len(t, req.rspAttachments, 2)
				//require.Nil(t, req.rspAttachments[0]) // todo @verytable
				require.Empty(t, req.rspAttachments[0])
				require.NotNil(t, req.rspAttachments[1])
				require.Empty(t, req.rspAttachments[1])
			}))

		require.NoError(t, err)
	})

	t.Run("Compression", func(t *testing.T) {
		req := &testservice.TReqCompression{
			RequestCodec: ptr.Int32(int32(compression.CodecIDLz4HighCompression)),
			Message:      ptr.String("This is a message string."),
		}

		rsp, err := c.Compression(context.Background(), req,
			WithAttachmentStrings(
				"This is an attachment string.",
				"640K ought to be enough for anybody.",
				"According to all known laws of aviation, there is no way that a bee should be able to fly.",
			),
			WithResponseCodec(compression.CodecIDLz4HighCompression),
			WithResponseCodec(compression.CodecIDSnappy),
			SendOptionAfterFunc(func(req *clientReq) {
				require.Len(t, req.rspAttachments, len(req.reqAttachments))

				for i := 0; i < len(req.rspAttachments); i++ {
					require.Equal(t, req.reqAttachments[i], req.rspAttachments[i])
				}
			}))

		require.NoError(t, err)
		require.Equal(t, *req.Message, *rsp.Message)
	})

	t.Run("ResponseStream", func(t *testing.T) {
		const blockCount = 1000

		newStream := func(method string) *ResponseStream {
			return NewResponseStream(context.Background(), func(ctx context.Context, opt SendOption) error {
				req := &testservice.TReqStreamingStatistics{BlockCount: ptr.Int32(blockCount)}
				return c.send(ctx, method, req, &testservice.TRspStreamingStatistics{}, opt)
			})
		}

		t.Run("ReadAll", func(t *testing.T) {
			stream := newStream("StreamingStatistics")
			defer stream.Close()

			for range blockCount {
				block, err := stream.Next()
				require.NoError(t, err)
				require.Equal(t, "abacaba", string(block))
			}

			_, err := stream.Next()
			require.Equal(t, io.EOF, err)
		})

		t.Run("Compression", func(t *testing.T) {
			for _, codec := range []compression.CodecID{
				compression.CodecIDSnappy,
				compression.CodecIDZstd3,
				compression.CodecIDBrotli6,
			} {
				t.Run(codec.String(), func(t *testing.T) {
					stream := NewResponseStream(context.Background(), func(ctx context.Context, opt SendOption) error {
						req := &testservice.TReqServerNotWriting{Sleep: ptr.Bool(false)}
						return c.send(ctx, "ServerNotWriting", req, &testservice.TRspServerNotWriting{}, opt, WithResponseCodec(codec))
					})
					defer stream.Close()

					block, err := stream.Next()
					require.NoError(t, err)
					require.Equal(t, "abacaba", string(block))

					_, err = stream.Next()
					require.Equal(t, io.EOF, err)
				})
			}
		})

		t.Run("Close", func(t *testing.T) {
			stream := newStream("StreamingStatistics")

			_, err := stream.Next()
			require.NoError(t, err)

			stream.Close()

			_, err = stream.Next()
			require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeCanceled), err)
		})

		t.Run("NoMethod", func(t *testing.T) {
			stream := newStream("NonExistingMethod")
			defer stream.Close()

			_, err := stream.Next()
			require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchMethod), err)
		})

		t.Run("OutOfOrderPayloads", func(t *testing.T) {
			stream := NewResponseStream(context.Background(), func(ctx context.Context, _ SendOption) error {
				<-ctx.Done()
				return ctx.Err()
			})
			defer stream.Close()

			stream.push(1, [][]byte{[]byte("b")})
			require.Empty(t, stream.queue)

			stream.push(0, [][]byte{[]byte("a")})
			require.Equal(t, [][]byte{[]byte("a"), []byte("b")}, stream.queue)
		})

		t.Run("DefaultTimeout", func(t *testing.T) {
			requestTimeout := func(ctx context.Context) *int64 {
				req := &clientReq{reqHeader: &rpc.TRequestHeader{}}
				NewResponseStream(ctx, func(_ context.Context, opt SendOption) error {
					opt.before(req)
					return nil
				}).Close()
				return req.reqHeader.Timeout
			}

			defaultTimeout := ptr.Int64(durationToMicroseconds(defaultTotalStreamingTimeout))
			require.Equal(t, defaultTimeout, requestTimeout(context.Background()))

			ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
			defer cancel()
			require.Nil(t, requestTimeout(ctx))
		})
	})
}

func TestClient_acknowledgement(t *testing.T) {
	defer goleak.VerifyNone(t)

	lsn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = lsn.Close() }()

	c := NewClient(context.Background(), lsn.Addr().String())
	defer func() {
		c.Close()
		<-c.Done()
	}()

	conn, err := lsn.Accept()
	require.NoError(t, err)

	server := NewBus(conn, Options{})
	defer server.Close()
	require.NoError(t, server.establishEncryption(true))

	packetID := guid.New()
	msg := [][]byte{binary.LittleEndian.AppendUint32(nil, uint32(msgStreamFeedback))}
	require.NoError(t, server.Send(packetID, msg, &busSendOptions{DeliveryTrackingLevel: DeliveryTrackingLevelFull}))

	ack, err := server.Receive()
	require.NoError(t, err)
	require.Equal(t, packetAck, ack.fixHeader.typ)
	require.Equal(t, packetID, ack.fixHeader.packetID)
}

func TestClient_expiredRequests(t *testing.T) {
	defer goleak.VerifyNone(t)

	lsn, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)

	c := NewClient(context.Background(), lsn.Addr().String())
	defer func() {
		c.Close()
		<-c.Done()
	}()

	// The RPC client retries a call with the same request id.
	requestID := guid.New()
	req := &testservice.TReqSomeCall{A: ptr.Int32(42)}

	var expiredRsp testservice.TRspSomeCall
	for _, timeout := range []SendOption{WithAckTimeout(0), WithRequestTimeout(0)} {
		err := c.Send(context.Background(), "TestService", "SomeCall", req, &expiredRsp, WithRequestID(requestID), timeout)
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeTimeout), err)
	}

	var calls atomic.Int32
	server := NewServer()
	server.RegisterMethod("TestService", "SomeCall", func(context.Context, *Request) (*Response, error) {
		calls.Add(1)
		return protoResponse(&testservice.TRspSomeCall{B: ptr.Int32(142)})
	})
	_, stop := serveTestListener(t, server, lsn)

	var rsp testservice.TRspSomeCall
	err = c.Send(context.Background(), "TestService", "SomeCall", req, &rsp, WithRequestID(requestID))
	stop()

	require.NoError(t, err)
	require.Equal(t, int32(142), rsp.GetB())
	require.Equal(t, int32(1), calls.Load())
	require.Nil(t, expiredRsp.B)
}

func TestTestServiceWithTLS(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, tlsConfig, stop := StartTestServiceWithTLS(t)
	defer stop()

	c := NewTestServiceClient(addr, WithEncryptionMode(EncryptionModeRequired), WithTLSConfig(tlsConfig))
	defer func() {
		c.Close()
		<-c.conn.Done()
	}()

	t.Run("Send", func(t *testing.T) {
		req := &testservice.TReqSomeCall{A: ptr.Int32(42)}

		rsp, err := c.SomeCall(context.Background(), req)
		require.NoError(t, err)
		require.Equal(t, int32(142), *rsp.B)
	})
}

func TestClient_CppWithoutChecksums(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			var config BusServerConfig
			if network == "tcp" {
				config.GenerateChecksums = ptr.Bool(false)
			}
			addr, stop := StartTestServiceWithConfig(t, network, config)
			defer stop()
			c := NewTestServiceClient(addr, WithNetwork(network))
			defer func() {
				c.Close()
				<-c.conn.Done()
			}()

			var attachments [][]byte
			_, err := c.RegularAttachments(t.Context(), &testservice.TReqRegularAttachments{},
				WithAttachmentStrings("one", "two"), WithResponseAttachments(&attachments))
			require.NoError(t, err)
			require.Equal(t, [][]byte{[]byte("one_"), []byte("two_")}, attachments)
		})
	}
}

func TestClient_WithNetwork(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	ipv4Addr := net.JoinHostPort("127.0.0.1", port)

	t.Run("DefaultConnects", func(t *testing.T) {
		c := NewTestServiceClient(ipv4Addr)
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		_, err := c.DoNothing(context.Background(), &testservice.TReqDoNothing{})
		require.NoError(t, err)
	})

	t.Run("TCP4ConnectsToIPv4", func(t *testing.T) {
		c := NewTestServiceClient(ipv4Addr, WithNetwork("tcp4"))
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		_, err := c.DoNothing(context.Background(), &testservice.TReqDoNothing{})
		require.NoError(t, err)
	})

	t.Run("TCP6FailsForIPv4Address", func(t *testing.T) {
		c := NewTestServiceClient(ipv4Addr, WithNetwork("tcp6"))
		defer func() {
			c.Close()
			<-c.conn.Done()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := c.DoNothing(ctx, &testservice.TReqDoNothing{})
		require.Error(t, err)
	})
}

func TestClient_stress(t *testing.T) {
	defer goleak.VerifyNone(t)

	addr, stop := StartTestService(t)
	defer stop()

	c := NewTestServiceClient(addr)
	defer func() {
		c.Close()
		<-c.conn.Done()
	}()

	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			req := &testservice.TReqSomeCall{A: ptr.Int32(int32(i))}
			rsp, err := c.SomeCall(context.Background(), req)
			require.NoError(t, err)
			require.Equal(t, int32(i+100), *rsp.B)
		}(i)
	}

	wg.Wait()
}
