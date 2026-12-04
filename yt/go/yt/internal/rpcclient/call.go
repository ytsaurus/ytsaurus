package rpcclient

import (
	"context"

	"github.com/cenkalti/backoff/v4"
	"github.com/golang/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/client/api/rpc_proxy"
	"go.ytsaurus.tech/yt/go/yt"
)

type Call struct {
	Method      Method
	Req         Request
	Attachments [][]byte

	CallID guid.GUID

	RequestedProxy string
	SelectedProxy  string
	FixedProxy     bool
	Backoff        backoff.BackOff
	DisableRetries bool

	// The bus transport forwards RequiredServerFeatureIDs to the server. The gRPC transport rejects calls with these IDs.
	RequiredServerFeatureIDs []int32

	rspAttachments [][]byte
}

type Request interface {
	proto.Message

	Log() []log.Field
	Path() (string, bool)
}

type ProtoMultiLookupResp interface {
	proto.Message

	GetSubresponses() []ProtoMultiLookupSubresp
}

type ProtoMultiLookupSubresp interface {
	ProtoRowset

	GetAttachmentCount() int32
	GetUnavailableKeyIndexes() []int32
}

type ProtoRowset interface {
	proto.Message

	GetRowsetDescriptor() *rpc_proxy.TRowsetDescriptor
}

type CallInvoker func(ctx context.Context, call *Call, rsp proto.Message) (err error)

func (c CallInvoker) Wrap(interceptor CallInterceptor) CallInvoker {
	return func(ctx context.Context, call *Call, rsp proto.Message) (err error) {
		return interceptor(ctx, call, c, rsp)
	}
}

type CallInterceptor func(ctx context.Context, call *Call, invoke CallInvoker, rsp proto.Message) (err error)

type ReadRowInvoker func(ctx context.Context, call *Call, rsp ProtoRowset) (r yt.TableReader, err error)

func (c ReadRowInvoker) Wrap(interceptor ReadRowInterceptor) ReadRowInvoker {
	return func(ctx context.Context, call *Call, rsp ProtoRowset) (r yt.TableReader, err error) {
		return interceptor(ctx, call, c, rsp)
	}
}

type ReadRowInterceptor func(ctx context.Context, call *Call, invoke ReadRowInvoker, rsp ProtoRowset) (r yt.TableReader, err error)

type MultiLookupInvoker func(ctx context.Context, call *Call, rsp ProtoMultiLookupResp) (readers []yt.TableReader, err error)

func (c MultiLookupInvoker) Wrap(interceptor MultiLookupInterceptor) MultiLookupInvoker {
	return func(ctx context.Context, call *Call, rsp ProtoMultiLookupResp) (readers []yt.TableReader, err error) {
		return interceptor(ctx, call, c, rsp)
	}
}

type MultiLookupInterceptor func(ctx context.Context, call *Call, invoke MultiLookupInvoker, rsp ProtoMultiLookupResp) (readers []yt.TableReader, err error)
