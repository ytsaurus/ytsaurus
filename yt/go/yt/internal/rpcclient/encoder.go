package rpcclient

import (
	"context"
	"io"
	"strconv"

	"github.com/golang/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/client/api/common"
	"go.ytsaurus.tech/yt/go/proto/client/api/rpc_proxy"
	"go.ytsaurus.tech/yt/go/proto/client/tablet_client"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type rpcProxyFeature int32

const (
	rpcProxyFeatureGetInSyncWithoutKeys rpcProxyFeature = 0
	rpcProxyFeatureWideLocks            rpcProxyFeature = 1
)

func (feature rpcProxyFeature) String() string {
	switch feature {
	case rpcProxyFeatureGetInSyncWithoutKeys:
		return "GetInSyncWithoutKeys"
	case rpcProxyFeatureWideLocks:
		return "WideLocks"
	default:
		return strconv.FormatInt(int64(feature), 10)
	}
}

// Encoder is adapter between typed and untyped layer of API.
type Encoder struct {
	ClockClusterTag yt.CellTag

	StartCall func() *Call

	Invoke            CallInvoker
	InvokeInTx        CallInvoker
	InvokeStream      CallInvoker
	InvokeReadRow     ReadRowInvoker
	InvokeMultiLookup MultiLookupInvoker
}

func (e *Encoder) newCall(method Method, req Request, attachments [][]byte) *Call {
	call := e.StartCall()
	call.Method = method
	call.Req = req
	call.Attachments = attachments
	call.CallID = guid.New()
	return call
}

func (e *Encoder) CreateNode(
	ctx context.Context,
	path ypath.YPath,
	typ yt.NodeType,
	opts *yt.CreateNodeOptions,
) (id yt.NodeID, err error) {
	if opts == nil {
		opts = &yt.CreateNodeOptions{}
	}

	attrs, err := convertAttributes(opts.Attributes)
	if err != nil {
		err = xerrors.Errorf("unable to serialize attributes: %w", err)
		return
	}

	objectType, err := convertObjectType(typ)
	if err != nil {
		return
	}

	req := &rpc_proxy.TReqCreateNode{
		Path:                 []byte(path.YPath().String()),
		Type:                 ptr.Int32(int32(objectType)),
		Attributes:           attrs,
		Recursive:            &opts.Recursive,
		Force:                &opts.Force,
		IgnoreExisting:       &opts.IgnoreExisting,
		LockExisting:         nil, // todo check unimportant
		IgnoreTypeMismatch:   &opts.IgnoreTypeMismatch,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodCreateNode, NewCreateNodeRequest(req), nil)

	var rsp rpc_proxy.TRspCreateNode
	if err = e.Invoke(ctx, call, &rsp); err != nil {
		return
	}

	id = makeNodeID(rsp.NodeId)
	return
}

func (e *Encoder) CreateObject(
	ctx context.Context,
	typ yt.NodeType,
	opts *yt.CreateObjectOptions,
) (id yt.NodeID, err error) {
	if opts == nil {
		opts = &yt.CreateObjectOptions{}
	}

	attrs, err := convertAttributes(opts.Attributes)
	if err != nil {
		err = xerrors.Errorf("unable to serialize attributes: %w", err)
		return
	}

	objectType, err := convertObjectType(typ)
	if err != nil {
		return
	}

	req := &rpc_proxy.TReqCreateObject{
		Type:            ptr.Int32(int32(objectType)),
		Attributes:      attrs,
		IgnoreExisting:  &opts.IgnoreExisting,
		MutatingOptions: convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodCreateObject, NewCreateObjectRequest(req), nil)

	var rsp rpc_proxy.TRspCreateObject
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	id = makeNodeID(rsp.GetObjectId())
	return
}

func (e *Encoder) NodeExists(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.NodeExistsOptions,
) (ok bool, err error) {
	if opts == nil {
		opts = &yt.NodeExistsOptions{}
	}

	req := &rpc_proxy.TReqExistsNode{
		Path:                              []byte(path.YPath().String()),
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:               nil, // todo
		MasterReadOptions:                 convertMasterReadOptions(opts.MasterReadOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}

	call := e.newCall(MethodNodeExists, NewNodeExistsRequest(req), nil)

	var rsp rpc_proxy.TRspExistsNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	ok = rsp.GetExists()
	return
}

func (e *Encoder) RemoveNode(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.RemoveNodeOptions,
) (err error) {
	if opts == nil {
		opts = &yt.RemoveNodeOptions{}
	}

	req := &rpc_proxy.TReqRemoveNode{
		Path:                 []byte(path.YPath().String()),
		Recursive:            &opts.Recursive,
		Force:                &opts.Force,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodRemoveNode, NewRemoveNodeRequest(req), nil)

	var rsp rpc_proxy.TRspRemoveNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) GetNode(
	ctx context.Context,
	path ypath.YPath,
	result any,
	opts *yt.GetNodeOptions,
) (err error) {
	if opts == nil {
		opts = &yt.GetNodeOptions{}
	}

	req := &rpc_proxy.TReqGetNode{
		Path: []byte(path.YPath().String()),
		// COMPAT(max42): after 22.3 is everywhere, drop legacy field.
		LegacyAttributes:                  convertLegacyAttributeKeys(opts.Attributes),
		Attributes:                        convertAttributeFilter(opts.Attributes),
		MaxSize:                           opts.MaxSize,
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:               convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MasterReadOptions:                 convertMasterReadOptions(opts.MasterReadOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}

	call := e.newCall(MethodGetNode, NewGetNodeRequest(req), nil)

	var rsp rpc_proxy.TRspGetNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return err
	}

	if err := yson.Unmarshal(rsp.Value, result); err != nil {
		return err
	}

	return nil
}

func (e *Encoder) SetNode(
	ctx context.Context,
	path ypath.YPath,
	value any,
	opts *yt.SetNodeOptions,
) (err error) {
	if opts == nil {
		opts = &yt.SetNodeOptions{}
	}

	valueBytes, err := yson.Marshal(value)
	if err != nil {
		err = xerrors.Errorf("unable to serialize value: %w", err)
		return
	}

	req := &rpc_proxy.TReqSetNode{
		Path:                              []byte(path.YPath().String()),
		Value:                             valueBytes,
		Recursive:                         &opts.Recursive,
		Force:                             &opts.Force,
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:               convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:                   convertMutatingOptions(opts.MutatingOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}

	call := e.newCall(MethodSetNode, NewSetNodeRequest(req), nil)

	var rsp rpc_proxy.TRspSetNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return err
	}

	return nil
}

func (e *Encoder) MultisetAttributes(
	ctx context.Context,
	path ypath.YPath,
	attrs map[string]any,
	opts *yt.MultisetAttributesOptions,
) (err error) {
	if opts == nil {
		opts = &yt.MultisetAttributesOptions{}
	}

	subrequests := make([]*rpc_proxy.TReqMultisetAttributesNode_TSubrequest, 0, len(attrs))
	for key, value := range attrs {
		valueBytes, err := yson.Marshal(value)
		if err != nil {
			return xerrors.Errorf("unable to serialize attribute %q: %w", value, err)
		}

		subrequests = append(subrequests, &rpc_proxy.TReqMultisetAttributesNode_TSubrequest{
			Attribute: ptr.String(key),
			Value:     valueBytes,
		})
	}

	req := &rpc_proxy.TReqMultisetAttributesNode{
		Path:                              []byte(path.YPath().String()),
		Subrequests:                       subrequests,
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:               convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:                   convertMutatingOptions(opts.MutatingOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}

	call := e.newCall(MethodMultisetAttributesNode, NewMultisetAttributesRequest(req), nil)

	var rsp rpc_proxy.TRspMultisetAttributesNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return err
	}

	return nil
}

func (e *Encoder) ListNode(
	ctx context.Context,
	path ypath.YPath,
	result any,
	opts *yt.ListNodeOptions,
) (err error) {
	if opts == nil {
		opts = &yt.ListNodeOptions{}
	}

	req := &rpc_proxy.TReqListNode{
		Path: []byte(path.YPath().String()),
		// COMPAT(max42): after 22.3 is everywhere, drop legacy field.
		LegacyAttributes:                  convertLegacyAttributeKeys(opts.Attributes),
		Attributes:                        convertAttributeFilter(opts.Attributes),
		MaxSize:                           opts.MaxSize,
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:               convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MasterReadOptions:                 convertMasterReadOptions(opts.MasterReadOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}

	call := e.newCall(MethodListNode, NewListNodeRequest(req), nil)

	var rsp rpc_proxy.TRspListNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return err
	}

	if err := yson.Unmarshal(rsp.Value, result); err != nil {
		return err
	}

	return nil
}

func (e *Encoder) CopyNode(
	ctx context.Context,
	src ypath.YPath,
	dst ypath.YPath,
	opts *yt.CopyNodeOptions,
) (id yt.NodeID, err error) {
	options := yt.CopyNodeOptions{}
	if opts != nil {
		options = *opts
	}

	var rsp rpc_proxy.TRspCopyNode
	err = e.copyMove(ctx,
		&rsp,
		MethodCopyNode,
		func(enableCrossCellCopying bool) Request {
			req := &rpc_proxy.TReqCopyNode{
				SrcPath:                   []byte(src.YPath().String()),
				DstPath:                   []byte(dst.YPath().String()),
				Recursive:                 &options.Recursive,
				Force:                     &options.Force,
				PreserveAccount:           options.PreserveAccount,
				PreserveCreationTime:      options.PreserveCreationTime,
				PreserveModificationTime:  nil, // todo
				PreserveExpirationTime:    options.PreserveExpirationTime,
				PreserveExpirationTimeout: options.PreserveExpirationTimeout,
				PreserveOwner:             nil, // todo
				PreserveAcl:               nil, // todo
				IgnoreExisting:            &options.IgnoreExisting,
				LockExisting:              nil, // todo
				PessimisticQuotaCheck:     options.PessimisticQuotaCheck,
				EnableCrossCellCopying:    ptr.Bool(enableCrossCellCopying),
				TransactionalOptions:      convertTransactionOptions(options.TransactionOptions),
				PrerequisiteOptions:       convertPrerequisiteOptions(options.PrerequisiteOptions),
				MutatingOptions:           convertMutatingOptions(options.MutatingOptions),
			}
			return NewCopyNodeRequest(req)
		},
	)
	if err != nil {
		return
	}

	id = makeNodeID(rsp.GetNodeId())
	return
}

func (e *Encoder) MoveNode(
	ctx context.Context,
	src ypath.YPath,
	dst ypath.YPath,
	opts *yt.MoveNodeOptions,
) (id yt.NodeID, err error) {
	options := yt.MoveNodeOptions{}
	if opts != nil {
		options = *opts
	}
	var rsp rpc_proxy.TRspMoveNode
	err = e.copyMove(ctx,
		&rsp,
		MethodMoveNode,
		func(enableCrossCellCopying bool) Request {
			req := &rpc_proxy.TReqMoveNode{
				SrcPath:                   []byte(src.YPath().String()),
				DstPath:                   []byte(dst.YPath().String()),
				Recursive:                 &options.Recursive,
				Force:                     &options.Force,
				PreserveAccount:           options.PreserveAccount,
				PreserveCreationTime:      nil, // todo
				PreserveModificationTime:  nil, // todo
				PreserveExpirationTime:    options.PreserveExpirationTime,
				PreserveExpirationTimeout: options.PreserveExpirationTimeout,
				PreserveOwner:             nil, // todo
				PessimisticQuotaCheck:     options.PessimisticQuotaCheck,
				EnableCrossCellCopying:    ptr.Bool(enableCrossCellCopying),
				TransactionalOptions:      convertTransactionOptions(options.TransactionOptions),
				PrerequisiteOptions:       convertPrerequisiteOptions(options.PrerequisiteOptions),
				MutatingOptions:           convertMutatingOptions(options.MutatingOptions),
			}
			return NewMoveNodeRequest(req)
		},
	)
	if err != nil {
		return
	}

	id = makeNodeID(rsp.GetNodeId())
	return
}

func (e *Encoder) copyMove(
	ctx context.Context,
	rsp proto.Message,
	method Method,
	newRequest func(enableCrossCellCopying bool) Request,
) (err error) {
	// try copy/move without any extra protection.
	err = e.Invoke(ctx, e.newCall(method, newRequest(false), nil), rsp)
	if yterrors.ContainsErrorCode(err, yterrors.CodeCrossCellAdditionalPath) {
		// it's copy/move from portal, make it retryable.
		err = e.InvokeInTx(ctx, e.newCall(method, newRequest(true), nil), rsp)
	}
	return
}

func (e *Encoder) LinkNode(
	ctx context.Context,
	target ypath.YPath,
	link ypath.YPath,
	opts *yt.LinkNodeOptions,
) (id yt.NodeID, err error) {
	if opts == nil {
		opts = &yt.LinkNodeOptions{}
	}

	req := &rpc_proxy.TReqLinkNode{
		SrcPath:              []byte(target.YPath().String()),
		DstPath:              []byte(link.YPath().String()),
		Recursive:            &opts.Recursive,
		Force:                &opts.Force,
		IgnoreExisting:       &opts.IgnoreExisting,
		LockExisting:         nil, // todo
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodLinkNode, NewLinkNodeRequest(req), nil)

	var rsp rpc_proxy.TRspMoveNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	id = makeNodeID(rsp.GetNodeId())
	return
}

func (e *Encoder) Concatenate(
	ctx context.Context,
	sources []ypath.YPath,
	destination ypath.YPath,
	opts *yt.ConcatenateOptions,
) (err error) {
	if opts == nil {
		opts = &yt.ConcatenateOptions{}
	}

	srcPaths := make([][]byte, 0, len(sources))
	for _, source := range sources {
		srcPath, err := convertRichPath(source)
		if err != nil {
			return xerrors.Errorf("unable to serialize source path: %w", err)
		}
		srcPaths = append(srcPaths, srcPath)
	}

	dstPath, err := convertRichPath(destination)
	if err != nil {
		return xerrors.Errorf("unable to serialize destination path: %w", err)
	}

	req := &rpc_proxy.TReqConcatenateNodes{
		SrcPaths:             srcPaths,
		DstPath:              dstPath,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
	}

	call := e.newCall(MethodConcatenateNodes, NewConcatenateNodesRequest(req), nil)

	// The server rejects retries by mutation id, so every attempt needs its own transaction.
	return e.InvokeInTx(ctx, call, &rpc_proxy.TRspConcatenateNodes{})
}

var _ yt.FileClient = (*client)(nil)

func (e *Encoder) WriteFile(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.WriteFileOptions,
) (w io.WriteCloser, err error) {
	return nil, xerrors.New("implement me")
}

func (e *Encoder) ReadFile(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.ReadFileOptions,
) (r io.ReadCloser, err error) {
	return nil, xerrors.New("implement me")
}

func (e *Encoder) PutFileToCache(
	ctx context.Context,
	path ypath.YPath,
	md5 string,
	opts *yt.PutFileToCacheOptions,
) (cachedPath ypath.YPath, err error) {
	return nil, xerrors.New("implement me")
}

func (e *Encoder) GetFileFromCache(
	ctx context.Context,
	md5 string,
	opts *yt.GetFileFromCacheOptions,
) (path ypath.YPath, err error) {
	return ypath.Path(""), xerrors.New("implement me")
}

var _ yt.TableClient = (*client)(nil)

func (e *Encoder) WriteTable(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.WriteTableOptions,
) (w yt.TableWriter, err error) {
	return nil, xerrors.New("implement me")
}

func (e *Encoder) PartitionTables(
	ctx context.Context,
	paths []ypath.YPath,
	opts *yt.PartitionTablesOptions,
) (partitions yt.MultiTablePartitions, err error) {
	if opts == nil {
		opts = &yt.PartitionTablesOptions{}
	}

	mode, err := convertPartitionMode(opts.PartitionMode)
	if err != nil {
		return
	}

	req := &rpc_proxy.TReqPartitionTables{
		PartitionMode:     mode,
		MaxPartitionCount: intPtrToInt32Ptr(opts.MaxPartitionCount),
		// The server takes an unset flag for false and then fails a request that exceeds MaxPartitionCount.
		AdjustDataWeightPerPartition: ptr.Bool(true),
		EnableCookies:                opts.EnableCookies,
		TransactionalOptions:         convertTransactionOptions(opts.TransactionOptions),
	}
	// The server makes a partition of every row if it gets zero weight.
	if opts.DataWeightPerPartition != 0 {
		req.DataWeightPerPartition = &opts.DataWeightPerPartition
	}
	for _, path := range paths {
		rawPath, err := convertRichPath(path)
		if err != nil {
			return partitions, xerrors.Errorf("unable to serialize path: %w", err)
		}
		req.Paths = append(req.Paths, rawPath)
	}

	call := e.newCall(MethodPartitionTables, NewPartitionTablesRequest(req), nil)

	var rsp rpc_proxy.TRspPartitionTables
	if err = e.Invoke(ctx, call, &rsp); err != nil {
		return
	}

	partitions.Partitions, err = makeTablePartitions(rsp.GetPartitions())
	return
}

func (e *Encoder) GetTableColumnarStatistics(
	ctx context.Context,
	paths []ypath.YPath,
	options *yt.GetTableColumnarStatisticsOptions,
) (statistics []yt.ColumnarStatistics, err error) {
	return nil, xerrors.New("implement me")
}

var _ yt.DistributedWriteClient = (*client)(nil)

func (e *Encoder) StartDistributedWriteSession(
	ctx context.Context,
	path ypath.YPath,
	options *yt.StartDistributedWriteSessionOptions,
) (result yt.DistributedWriteSessionWithCookies, err error) {
	return yt.DistributedWriteSessionWithCookies{}, xerrors.New("implement me")
}

func (e *Encoder) PingDistributedWriteSession(
	ctx context.Context,
	session yt.DistributedWriteSession,
	options *yt.PingDistributedWriteSessionOptions,
) (err error) {
	return xerrors.New("implement me")
}

func (e *Encoder) FinishDistributedWriteSession(
	ctx context.Context,
	session yt.DistributedWriteSession,
	results []yt.WriteFragmentResult,
	options *yt.FinishDistributedWriteSessionOptions,
) (err error) {
	return xerrors.New("implement me")
}

func (e *Encoder) WriteTableFragment(
	ctx context.Context,
	cookie yt.WriteFragmentCookie,
	options *yt.TableFragmentWriterOptions,
) (w yt.TableFragmentWriter, err error) {
	return nil, xerrors.New("implement me")
}

var _ yt.DistributedWriteFileClient = (*client)(nil)

func (e *Encoder) StartDistributedWriteFileSession(
	ctx context.Context,
	path ypath.YPath,
	options *yt.StartDistributedWriteFileSessionOptions,
) (result yt.DistributedWriteFileSessionWithCookies, err error) {
	return yt.DistributedWriteFileSessionWithCookies{}, xerrors.New("implement me")
}

func (e *Encoder) PingDistributedWriteFileSession(
	ctx context.Context,
	session yt.DistributedWriteFileSession,
	options *yt.PingDistributedWriteFileSessionOptions,
) (err error) {
	return xerrors.New("implement me")
}

func (e *Encoder) FinishDistributedWriteFileSession(
	ctx context.Context,
	session yt.DistributedWriteFileSession,
	results []yt.WriteFileFragmentResult,
	options *yt.FinishDistributedWriteFileSessionOptions,
) (err error) {
	return xerrors.New("implement me")
}

func (e *Encoder) WriteFileFragment(
	ctx context.Context,
	cookie yt.WriteFileFragmentCookie,
	options *yt.FileFragmentWriterOptions,
) (w yt.FileFragmentWriter, err error) {
	return nil, xerrors.New("implement me")
}

var _ yt.TabletClient = (*client)(nil)

func (e *Encoder) SelectRows(
	ctx context.Context,
	query string,
	opts *yt.SelectRowsOptions,
) (r yt.TableReader, err error) {
	if opts == nil {
		opts = &yt.SelectRowsOptions{}
	}

	versionedReadOptions, err := convertVersionedReadOptions(opts.VersionedReadOptions)
	if err != nil {
		return
	}

	placeholderValues, err := convertPlaceHolderValues(opts.PlaceholderValues)
	if err != nil {
		err = xerrors.Errorf("unable to serialize placeholder values: %w", err)
		return
	}

	req := &rpc_proxy.TReqSelectRows{
		Query: ptr.String(query),

		Timestamp:            convertTimestamp(opts.Timestamp),
		RetentionTimestamp:   nil, // todo
		VersionedReadOptions: versionedReadOptions,

		InputRowLimit:             intPtrToUint64Ptr(opts.InputRowLimit),
		OutputRowLimit:            intPtrToUint64Ptr(opts.OutputRowLimit),
		RangeExpansionLimit:       nil, // todo
		FailOnIncompleteResult:    opts.FailOnIncompleteResult,
		VerboseLogging:            nil, // todo
		EnableCodeCache:           nil, // todo
		MaxSubqueries:             nil, // todo
		AllowFullScan:             nil, // todo
		AllowJoinWithoutIndex:     nil, // todo
		UdfRegistryPath:           nil, // todo
		MemoryLimitPerNode:        nil, // todo
		ExecutionPool:             nil, // todo
		ReplicaConsistency:        nil, // todo
		PlaceholderValues:         placeholderValues,
		UseCanonicalNullRelations: opts.UseCanonicalNullRelations,

		SuppressableAccessTrackingOptions: nil, // todo
	}

	call := e.newCall(MethodSelectRows, NewSelectRowsRequest(req), nil)

	var rsp rpc_proxy.TRspSelectRows
	return e.InvokeReadRow(ctx, call, &rsp)
}

func (e *Encoder) LookupRows(
	ctx context.Context,
	path ypath.Path,
	keys []any,
	opts *yt.LookupRowsOptions,
) (r yt.TableReader, err error) {
	if opts == nil {
		opts = &yt.LookupRowsOptions{}
	}

	versionedReadOptions, err := convertVersionedReadOptions(opts.VersionedReadOptions)
	if err != nil {
		return
	}

	attachments, descriptor, err := encodeToWire(keys)
	if err != nil {
		err = xerrors.Errorf("unable to encode request into wire format: %w", err)
		return
	}

	req := &rpc_proxy.TReqLookupRows{
		Path:                 []byte(path.String()),
		Timestamp:            convertTimestamp(opts.Timestamp),
		Columns:              opts.Columns,
		KeepMissingRows:      &opts.KeepMissingRows,
		EnablePartialResult:  nil, // todo
		UseLookupCache:       nil, // todo
		TabletReadOptions:    nil, // todo
		MultiplexingBand:     nil, // todo
		RowsetDescriptor:     descriptor,
		VersionedReadOptions: versionedReadOptions,
	}

	call := e.newCall(MethodLookupRows, NewLookupRowsRequest(req), attachments)
	var rsp rpc_proxy.TRspLookupRows
	return e.InvokeReadRow(ctx, call, &rsp)
}

func (e *Encoder) MultiLookupRows(
	ctx context.Context,
	subrequests []yt.MultiLookupSubrequest,
	opts *yt.MultiLookupRowsOptions,
) (readers []yt.TableReader, err error) {
	if opts == nil {
		opts = &yt.MultiLookupRowsOptions{}
	}

	var attachments [][]byte
	var subreqs []*rpc_proxy.TReqMultiLookup_TSubrequest

	for _, subreq := range subrequests {
		subAttachments, descriptor, err := encodeToWire(subreq.Keys)
		if err != nil {
			return nil, xerrors.Errorf("unable to encode subrequest into wire format: %w", err)
		}

		attachments = append(attachments, subAttachments...)

		protoSubreq := &rpc_proxy.TReqMultiLookup_TSubrequest{
			Path:                []byte(subreq.Path.String()),
			Columns:             subreq.Columns,
			KeepMissingRows:     subreq.KeepMissingRows,
			EnablePartialResult: subreq.EnablePartialResult,
			UseLookupCache:      subreq.UseLookupCache,
			RowsetDescriptor:    descriptor,
			AttachmentCount:     proto.Int32(int32(len(subAttachments))),
		}

		subreqs = append(subreqs, protoSubreq)
	}

	req := &rpc_proxy.TReqMultiLookup{
		Subrequests:        subreqs,
		Timestamp:          convertTimestamp(opts.Timestamp),
		RetentionTimestamp: convertTimestamp(opts.RetentionTimestamp),
		ReplicaConsistency: convertReplicaConsistency(opts.ReplicaConsistency),
		TabletReadOptions:  convertTabletReadOptions(opts.TabletReadOptions),
		MultiplexingBand:   convertMultiplexingBandOptions(opts.MultiplexingBandOptions),
	}

	call := e.newCall(MethodMultiLookup, NewMultiLookupRequest(req), attachments)
	var rsp rpc_proxy.TRspMultiLookup

	return e.InvokeMultiLookup(ctx, call, &multiLookupRespWrapper{&rsp})
}

func (e *Encoder) lockRows(
	ctx context.Context,
	path ypath.Path,
	locks []string,
	lockType yt.LockType,
	keys []any,
	opts *yt.LockRowsOptions,
	atomicity yt.Atomicity,
) (err error) {
	if err := validateLockRows(path, locks); err != nil {
		return err
	}
	if len(keys) == 0 {
		return nil
	}

	if opts == nil {
		opts = &yt.LockRowsOptions{}
	}

	reqMountInfo := &rpc_proxy.TReqGetTableMountInfo{
		Path: []byte(path.String()),
	}
	call := e.newCall(MethodGetTableMountInfo, NewGetTableMountInfoRequest(reqMountInfo), nil)

	var rspMountInfo rpc_proxy.TRspGetTableMountInfo
	if err = e.Invoke(ctx, call, &rspMountInfo); err != nil {
		return err
	}

	lockMask, err := buildLockMask(rspMountInfo.GetSchema(), atomicity == yt.AtomicityFull, locks, lockType)
	if err != nil {
		return yterrors.Err("unable to build lock mask",
			yterrors.Attr("path", path.String()),
			yterrors.Attr("method", "lock_rows"),
			err)
	}
	attachments, descriptor, err := encodeToWire(keys)
	if err != nil {
		return xerrors.Errorf("unable to encode request into wire format: %w", err)
	}

	modificationTypes := make([]rpc_proxy.ERowModificationType, 0, len(keys))
	for range keys {
		modificationTypes = append(modificationTypes, rpc_proxy.ERowModificationType_RMT_MODIFY)
	}

	req := &rpc_proxy.TReqModifyRows{
		TransactionId:        getTxID(opts.TransactionOptions),
		Path:                 []byte(path.String()),
		RowModificationTypes: modificationTypes,
		RowsetDescriptor:     descriptor,
	}
	sendOptions := encodeRowLocks(req, lockMask, len(keys))

	call = e.newCall(MethodModifyRows, NewLockRowsRequest(req), attachments)
	var rsp rpc_proxy.TRspModifyRows
	return e.Invoke(ctx, call, &rsp, sendOptions...)
}

func validateLockRows(path ypath.Path, locks []string) error {
	if len(locks) != 0 {
		return nil
	}

	return yterrors.Err("empty locks list",
		yterrors.Attr("path", path.String()),
		yterrors.Attr("method", "lock_rows"))
}

func encodeRowLocks(
	req *rpc_proxy.TReqModifyRows,
	lockMask *tablet_client.TLockMask,
	rowCount int,
) []bus.SendOption {
	req.RowLocks = make([]*tablet_client.TLockMask, rowCount)
	for index := range req.RowLocks {
		req.RowLocks[index] = lockMask
	}
	return []bus.SendOption{bus.WithRequiredServerFeatureIDs(int32(rpcProxyFeatureWideLocks))}
}

func buildLockMask(
	schema *common.TTableSchema,
	fullAtomicity bool,
	locks []string,
	lockType yt.LockType,
) (*tablet_client.TLockMask, error) {
	lockValue, err := convertLockType(lockType)
	if err != nil {
		return nil, err
	}

	lockIndexByName := make(map[string]int)
	if fullAtomicity {
		for _, column := range schema.GetColumns() {
			if column.SortOrder != nil || column.Expression != nil || column.Lock == nil {
				continue
			}
			if _, ok := lockIndexByName[column.GetLock()]; !ok {
				lockIndexByName[column.GetLock()] = len(lockIndexByName) + 1
			}
		}
	}

	mask := &tablet_client.TLockMask{Size: ptr.Int32(0)}
	for _, lock := range locks {
		index, ok := lockIndexByName[lock]
		if !ok {
			return nil, xerrors.Errorf("lock group %q not found in schema", lock)
		}

		if size := index + 1; int(mask.GetSize()) < size {
			mask.Size = ptr.Int32(int32(size))
		}
		wordIndex := index / 16
		for len(mask.Bitmap) <= wordIndex {
			mask.Bitmap = append(mask.Bitmap, 0)
		}
		shift := uint(index%16) * 4
		mask.Bitmap[wordIndex] &^= uint64(0xf) << shift
		mask.Bitmap[wordIndex] |= lockValue << shift
	}

	return mask, nil
}

// Values match ELockType codes from yt/yt/client/table_client/schema.h.
func convertLockType(lockType yt.LockType) (uint64, error) {
	switch lockType {
	case yt.LockTypeNone:
		return 0, nil
	case yt.LockTypeSharedWeak:
		return 1, nil
	case yt.LockTypeSharedStrong:
		return 2, nil
	case yt.LockTypeExclusive:
		return 3, nil
	default:
		return 0, xerrors.Errorf("unexpected lock type %q", lockType)
	}
}

func (e *Encoder) PushQueueProducerBatch(
	ctx context.Context,
	producerPath ypath.Path,
	queuePath ypath.Path,
	sessionID string,
	epoch int64,
	batch yt.RowBatch,
	opts *yt.PushQueueProducerOptions,
) (result *yt.PushQueueProducerResult, err error) {
	b := batch.(*rowBatch)

	if opts == nil {
		opts = &yt.PushQueueProducerOptions{}
	}

	req := &rpc_proxy.TReqPushQueueProducer{
		TransactionId:    getTxID(opts.TransactionOptions),
		ProducerPath:     []byte(producerPath.String()),
		QueuePath:        []byte(queuePath.String()),
		SessionId:        ptr.String(sessionID),
		Epoch:            ptr.Int64(epoch),
		SequenceNumber:   opts.SequenceNumber,
		RowsetDescriptor: b.descriptor,
	}
	if opts.UserMeta != nil {
		raw, err := yson.Marshal(opts.UserMeta)
		if err != nil {
			return nil, err
		}
		req.UserMeta = raw
	}

	call := e.newCall(MethodPushQueueProducer, NewPushQueueProducerRequest(req), b.attachments)
	var rsp rpc_proxy.TRspPushQueueProducer
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	result = &yt.PushQueueProducerResult{
		LastSequenceNumber: *rsp.LastSequenceNumber,
		SkippedRowCount:    *rsp.SkippedRowCount,
	}

	return
}

func (e *Encoder) PushQueueProducer(
	ctx context.Context,
	producerPath ypath.Path,
	queuePath ypath.Path,
	sessionID string,
	epoch int64,
	rows []any,
	opts *yt.PushQueueProducerOptions,
) (result *yt.PushQueueProducerResult, err error) {
	batch, err := buildBatch(rows)
	if err != nil {
		return nil, err
	}

	return e.PushQueueProducerBatch(ctx, producerPath, queuePath, sessionID, epoch, batch, opts)
}

func (e *Encoder) CreateQueueProducerSession(
	ctx context.Context,
	producerPath ypath.Path,
	queuePath ypath.Path,
	sessionID string,
	opts *yt.CreateQueueProducerSessionOptions,
) (result *yt.CreateQueueProducerSessionResult, err error) {

	if opts == nil {
		opts = &yt.CreateQueueProducerSessionOptions{}
	}

	req := &rpc_proxy.TReqCreateQueueProducerSession{
		ProducerPath:    []byte(producerPath.String()),
		QueuePath:       []byte(queuePath.String()),
		SessionId:       ptr.String(sessionID),
		MutatingOptions: convertMutatingOptions(opts.MutatingOptions),
	}
	if opts.UserMeta != nil {
		req.UserMeta, err = yson.Marshal(opts.UserMeta)
		if err != nil {
			return
		}
	}

	call := e.newCall(MethodCreateQueueProducerSession, NewCreateQueueProducerSessionRequest(req), nil)

	var rsp rpc_proxy.TRspCreateQueueProducerSession
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	result = &yt.CreateQueueProducerSessionResult{
		SequenceNumber: *rsp.SequenceNumber,
		Epoch:          *rsp.Epoch,
		UserMeta:       rsp.UserMeta,
	}

	return
}

func (e *Encoder) RemoveQueueProducerSession(
	ctx context.Context,
	producerPath ypath.Path,
	queuePath ypath.Path,
	sessionID string,
	opts *yt.RemoveQueueProducerSessionOptions,
) (err error) {

	req := &rpc_proxy.TReqRemoveQueueProducerSession{
		ProducerPath: []byte(producerPath.String()),
		QueuePath:    []byte(queuePath.String()),
		SessionId:    ptr.String(sessionID),
	}

	call := e.newCall(MethodRemoveQueueProducerSession, NewRemoveQueueProducerSessionRequest(req), nil)

	var rsp rpc_proxy.TRspRemoveQueueProducerSession
	return e.Invoke(ctx, call, &rsp)
}

func (e *Encoder) PullQueueConsumer(
	ctx context.Context,
	consumerPath ypath.Path,
	queuePath ypath.Path,
	opts *yt.PullQueueConsumerOptions,
) (r yt.TableReader, result *yt.PullQueueConsumerResult, err error) {
	if opts == nil {
		opts = &yt.PullQueueConsumerOptions{}
	}

	req := &rpc_proxy.TReqPullQueueConsumer{
		ConsumerPath:   []byte(consumerPath.String()),
		QueuePath:      []byte(queuePath.String()),
		Offset:         opts.Offset,
		PartitionIndex: opts.PartitionIndex,
		RowBatchReadOptions: &rpc_proxy.TRowBatchReadOptions{
			MaxRowCount:          opts.MaxRowCount,
			MaxDataWeight:        opts.MaxDataWeight,
			DataWeightPerRowHint: opts.DataWeightPerRowHint,
		},
	}

	call := e.newCall(MethodPullQueueConsumer, NewPullQueueConsumerRequest(req), nil)
	var rsp rpc_proxy.TRspPullQueueConsumer
	r, err = e.InvokeReadRow(ctx, call, &rsp)
	if err != nil {
		return
	}

	result = &yt.PullQueueConsumerResult{
		StartOffset: rsp.GetStartOffset(),
	}
	return
}

func (e *Encoder) AdvanceQueueConsumer(
	ctx context.Context,
	consumerPath ypath.Path,
	queuePath ypath.Path,
	opts *yt.AdvanceQueueConsumerOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AdvanceQueueConsumerOptions{}
	}

	req := &rpc_proxy.TReqAdvanceQueueConsumer{
		TransactionId:  getTxID(opts.TransactionOptions),
		ConsumerPath:   []byte(consumerPath.String()),
		QueuePath:      []byte(queuePath.String()),
		PartitionIndex: opts.PartitionIndex,
		OldOffset:      opts.OldOffset,
		NewOffset:      opts.NewOffset,
	}

	call := e.newCall(MethodAdvanceQueueConsumer, NewAdvanceQueueConsumerRequest(req), nil)
	var rsp rpc_proxy.TRspAdvanceQueueConsumer
	return e.Invoke(ctx, call, &rsp)
}

func (e *Encoder) RegisterQueueConsumer(
	ctx context.Context,
	queuePath ypath.Path,
	consumerPath ypath.Path,
	opts *yt.RegisterQueueConsumerOptions,
) (err error) {
	if opts == nil {
		opts = &yt.RegisterQueueConsumerOptions{}
	}

	req := &rpc_proxy.TReqRegisterQueueConsumer{
		QueuePath:    []byte(queuePath.String()),
		ConsumerPath: []byte(consumerPath.String()),
		Vital:        opts.Vital,
	}

	if len(opts.Partitions) > 0 {
		req.Partitions = &rpc_proxy.TReqRegisterQueueConsumer_TRegistrationPartitions{
			Items: opts.Partitions,
		}
	}

	call := e.newCall(MethodRegisterQueueConsumer, NewRegisterQueueConsumerRequest(req), nil)
	var rsp rpc_proxy.TRspRegisterQueueConsumer
	return e.Invoke(ctx, call, &rsp)
}

func (e *Encoder) UnregisterQueueConsumer(
	ctx context.Context,
	queuePath ypath.Path,
	consumerPath ypath.Path,
	opts *yt.UnregisterQueueConsumerOptions,
) (err error) {
	req := &rpc_proxy.TReqUnregisterQueueConsumer{
		QueuePath:    []byte(queuePath.String()),
		ConsumerPath: []byte(consumerPath.String()),
	}

	call := e.newCall(MethodUnregisterQueueConsumer, NewUnregisterQueueConsumerRequest(req), nil)
	var rsp rpc_proxy.TRspUnregisterQueueConsumer
	return e.Invoke(ctx, call, &rsp)
}

func (e *Encoder) InsertRowBatch(
	ctx context.Context,
	path ypath.Path,
	batch yt.RowBatch,
	opts *yt.InsertRowsOptions,
) (err error) {
	b := batch.(*rowBatch)
	if b.rowCount == 0 {
		return nil
	}

	if opts == nil {
		opts = &yt.InsertRowsOptions{}
	}

	modificationTypes := make([]rpc_proxy.ERowModificationType, 0, b.rowCount)
	for i := 0; i < b.rowCount; i++ {
		modificationTypes = append(modificationTypes, rpc_proxy.ERowModificationType_RMT_WRITE)
	}

	req := &rpc_proxy.TReqModifyRows{
		SequenceNumber:       nil, // todo
		TransactionId:        getTxID(opts.TransactionOptions),
		Path:                 []byte(path.String()),
		RowModificationTypes: modificationTypes,
		RowLegacyReadLocks:   nil, // todo
		RowLegacyLocks:       nil, // todo
		RowLocks:             nil, // todo
		RequireSyncReplica:   opts.RequireSyncReplica,
		UpstreamReplicaId:    nil, // todo
		RowsetDescriptor:     b.descriptor,
	}

	call := e.newCall(MethodModifyRows, NewInsertRowsRequest(req), b.attachments)
	var rsp rpc_proxy.TRspModifyRows
	err = e.Invoke(ctx, call, &rsp)

	return
}

func (e *Encoder) InsertRows(
	ctx context.Context,
	path ypath.Path,
	rows []any,
	opts *yt.InsertRowsOptions,
) (err error) {
	batch, err := buildBatch(rows)
	if err != nil {
		return err
	}

	return e.InsertRowBatch(ctx, path, batch, opts)
}

func (e *Encoder) DeleteRows(
	ctx context.Context,
	path ypath.Path,
	keys []any,
	opts *yt.DeleteRowsOptions,
) (err error) {
	if opts == nil {
		opts = &yt.DeleteRowsOptions{}
	}

	if len(keys) == 0 {
		return nil
	}

	attachments, descriptor, err := encodeToWire(keys)
	if err != nil {
		err = xerrors.Errorf("unable to encode request into wire format: %w", err)
		return
	}

	modificationTypes := make([]rpc_proxy.ERowModificationType, 0, len(keys))
	for i := 0; i < len(keys); i++ {
		modificationTypes = append(modificationTypes, rpc_proxy.ERowModificationType_RMT_DELETE)
	}

	req := &rpc_proxy.TReqModifyRows{
		SequenceNumber:       nil, // todo
		TransactionId:        getTxID(opts.TransactionOptions),
		Path:                 []byte(path.String()),
		RowModificationTypes: modificationTypes,
		RowLegacyReadLocks:   nil, // todo
		RowLegacyLocks:       nil, // todo
		RowLocks:             nil, // todo
		RequireSyncReplica:   opts.RequireSyncReplica,
		UpstreamReplicaId:    nil, // todo
		RowsetDescriptor:     descriptor,
	}

	call := e.newCall(MethodModifyRows, NewDeleteRowsRequest(req), attachments)
	var rsp rpc_proxy.TRspModifyRows
	err = e.Invoke(ctx, call, &rsp)

	return
}

var _ yt.MountClient = (*client)(nil)

func (e *Encoder) MountTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.MountTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.MountTableOptions{}
	}

	req := &rpc_proxy.TReqMountTable{
		Path:               []byte(path.YPath().String()),
		CellId:             convertGUIDPtr(opts.CellID),
		Freeze:             &opts.Freeze,
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions: convertTabletRangeOptions(opts.TabletRangeOptions),
		TargetCellIds:      convertGUIDs(opts.TargetCellIDs),
	}

	call := e.newCall(MethodMountTable, NewMountTableRequest(req), nil)

	var rsp rpc_proxy.TRspMountTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) UnmountTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.UnmountTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.UnmountTableOptions{}
	}

	req := &rpc_proxy.TReqUnmountTable{
		Path:               []byte(path.YPath().String()),
		Force:              &opts.Force,
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions: convertTabletRangeOptions(opts.TabletRangeOptions),
	}

	call := e.newCall(MethodUnmountTable, NewUnmountTableRequest(req), nil)

	var rsp rpc_proxy.TRspUnmountTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) RemountTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.RemountTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.RemountTableOptions{}
	}

	req := &rpc_proxy.TReqRemountTable{
		Path:               []byte(path.YPath().String()),
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions: convertTabletRangeOptions(opts.TabletRangeOptions),
	}

	call := e.newCall(MethodRemountTable, NewRemountTableRequest(req), nil)

	var rsp rpc_proxy.TRspRemountTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) ReshardTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.ReshardTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.ReshardTableOptions{}
	}

	attachments, err := encodePivotKeys(opts.PivotKeys)
	if err != nil {
		return xerrors.Errorf("unable to encode pivot keys: %w", err)
	}

	req := &rpc_proxy.TReqReshardTable{
		Path:                  []byte(path.YPath().String()),
		TabletCount:           intPtrToInt32Ptr(opts.TabletCount),
		Uniform:               nil, // todo
		MutatingOptions:       convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions:    convertTabletRangeOptions(opts.TabletRangeOptions),
		RowsetDescriptor:      nil,
		CumulativeDataWeights: opts.CumulativeDataWeights,
	}

	call := e.newCall(MethodReshardTable, NewReshardTableRequest(req), attachments)
	var rsp rpc_proxy.TRspReshardTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) AlterTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.AlterTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AlterTableOptions{}
	}

	schemaBytes, err := yson.Marshal(opts.Schema)
	if err != nil {
		return xerrors.Errorf("unable to serialize schema: %w", err)
	}

	req := &rpc_proxy.TReqAlterTable{
		Path:                 []byte(path.YPath().String()),
		Schema:               schemaBytes,
		Dynamic:              opts.Dynamic,
		UpstreamReplicaId:    convertGUIDPtr(opts.UpstreamReplicaID),
		SchemaModification:   nil, // todo
		TransactionalOptions: nil, // todo
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodAlterTable, NewAlterTableRequest(req), nil)

	var rsp rpc_proxy.TRspAlterTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) FreezeTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.FreezeTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.FreezeTableOptions{}
	}

	req := &rpc_proxy.TReqFreezeTable{
		Path:               []byte(path.YPath().String()),
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions: convertTabletRangeOptions(opts.TabletRangeOptions),
	}

	call := e.newCall(MethodFreezeTable, NewFreezeTableRequest(req), nil)

	var rsp rpc_proxy.TRspFreezeTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) UnfreezeTable(
	ctx context.Context,
	path ypath.Path,
	opts *yt.UnfreezeTableOptions,
) (err error) {
	if opts == nil {
		opts = &yt.UnfreezeTableOptions{}
	}

	req := &rpc_proxy.TReqUnfreezeTable{
		Path:               []byte(path.YPath().String()),
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
		TabletRangeOptions: convertTabletRangeOptions(opts.TabletRangeOptions),
	}

	call := e.newCall(MethodUnfreezeTable, NewUnfreezeTableRequest(req), nil)

	var rsp rpc_proxy.TRspUnfreezeTable
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) AlterTableReplica(
	ctx context.Context,
	id yt.NodeID,
	opts *yt.AlterTableReplicaOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AlterTableReplicaOptions{}
	}

	tableReplicaMode, err := convertTableReplicaMode(opts.Mode)
	if err != nil {
		return err
	}

	req := &rpc_proxy.TReqAlterTableReplica{
		ReplicaId:          convertGUID(guid.GUID(id)),
		Enabled:            opts.Enabled,
		Mode:               tableReplicaMode,
		PreserveTimestamps: nil, // todo
		Atomicity:          nil, // todo
		MutatingOptions:    convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodAlterTableReplica, NewAlterTableReplicaRequest(req), nil)

	var rsp rpc_proxy.TRspAlterTableReplica
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) CreateTableBackup(
	ctx context.Context,
	manifest yt.BackupManifest,
	options *yt.CreateTableBackupOptions,
) error {
	return xerrors.New("CreateTableBackup not implemented")
}

func (e *Encoder) RestoreTableBackup(
	ctx context.Context,
	manifest yt.BackupManifest,
	options *yt.RestoreTableBackupOptions,
) error {
	return xerrors.New("RestoreTableBackup not implemented")
}

func (e *Encoder) StartTx(
	ctx context.Context,
	opts *yt.StartTxOptions,
) (id yt.TxID, err error) {
	id, _, err = e.startTx(ctx, opts)

	return
}

func (e *Encoder) startTx(
	ctx context.Context,
	opts *yt.StartTxOptions,
) (id yt.TxID, ts yt.Timestamp, err error) {
	if opts == nil {
		opts = &yt.StartTxOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	attrs, err := convertAttributes(opts.Attributes)
	if err != nil {
		err = xerrors.Errorf("unable to serialize attributes: %w", err)
		return
	}

	txType := rpc_proxy.ETransactionType_TT_MASTER
	req := &rpc_proxy.TReqStartTransaction{
		Type:                       &txType,
		Timeout:                    convertDuration(opts.Timeout),
		Id:                         nil, // todo
		ParentId:                   convertParentTxID(opts.TransactionID),
		AutoAbort:                  nil, // todo
		Sticky:                     &opts.Sticky,
		Ping:                       &opts.Ping,
		PingAncestors:              &opts.PingAncestors,
		Atomicity:                  nil, // todo
		Durability:                 nil, // todo
		Attributes:                 attrs,
		Deadline:                   convertTime(opts.Deadline),
		PrerequisiteTransactionIds: convertPrerequisiteTxIDs(opts.PrerequisiteTransactionIDs),
		MutatingOptions:            convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodStartTransaction, NewStartTxRequest(req), nil)

	var rsp rpc_proxy.TRspStartTransaction
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	id = yt.TxID(makeNodeID(rsp.GetId()))
	ts = yt.Timestamp(rsp.GetStartTimestamp())

	return
}

func (e *Encoder) StartTabletTx(
	ctx context.Context,
	opts *yt.StartTabletTxOptions,
) (id yt.TxID, err error) {
	id, _, err = e.startTabletTx(ctx, opts)

	return
}

func (e *Encoder) startTabletTx(
	ctx context.Context,
	opts *yt.StartTabletTxOptions,
) (id yt.TxID, ts yt.Timestamp, err error) {
	if opts == nil {
		opts = &yt.StartTabletTxOptions{
			Sticky: true,
		}
	}

	atomicity, err := convertAtomicity(opts.Atomicity)
	if err != nil {
		return
	}

	txType := rpc_proxy.ETransactionType_TT_TABLET
	req := &rpc_proxy.TReqStartTransaction{
		Type:                       &txType,
		Timeout:                    convertDuration(opts.Timeout),
		Id:                         nil, // todo
		ParentId:                   nil, // todo
		AutoAbort:                  nil, // todo
		Sticky:                     &opts.Sticky,
		Ping:                       nil, // todo
		PingAncestors:              nil, // todo
		Atomicity:                  atomicity,
		Durability:                 nil, // todo
		Attributes:                 nil, // todo
		Deadline:                   nil, // todo
		PrerequisiteTransactionIds: convertPrerequisiteTxIDs(opts.PrerequisiteTransactionIDs),
	}

	call := e.newCall(MethodStartTransaction, NewStartTxRequest(req), nil)

	var rsp rpc_proxy.TRspStartTransaction
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	id = yt.TxID(makeNodeID(rsp.GetId()))
	ts = yt.Timestamp(rsp.GetStartTimestamp())

	return
}

func (e *Encoder) PingTx(
	ctx context.Context,
	id yt.TxID,
	opts *yt.PingTxOptions,
) (err error) {
	if opts == nil {
		opts = &yt.PingTxOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	req := &rpc_proxy.TReqPingTransaction{
		TransactionId: convertTxID(id),
		PingAncestors: &opts.PingAncestors,
	}

	call := e.newCall(MethodPingTransaction, NewPingTxRequest(req), nil)

	var rsp rpc_proxy.TRspPingTransaction
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) AbortTx(
	ctx context.Context,
	id yt.TxID,
	opts *yt.AbortTxOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AbortTxOptions{}
	}

	req := &rpc_proxy.TReqAbortTransaction{
		TransactionId:   convertTxID(id),
		MutatingOptions: convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodAbortTransaction, NewAbortTxRequest(req), nil)

	var rsp rpc_proxy.TRspAbortTransaction
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) CommitTx(
	ctx context.Context,
	id yt.TxID,
	opts *yt.CommitTxOptions,
) (err error) {
	if opts == nil {
		opts = &yt.CommitTxOptions{}
	}

	req := &rpc_proxy.TReqCommitTransaction{
		TransactionId:       convertTxID(id),
		PrerequisiteOptions: convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MutatingOptions:     convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodCommitTransaction, NewCommitTxRequest(req), nil)

	var rsp rpc_proxy.TRspCommitTransaction
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) AddMember(
	ctx context.Context,
	group string,
	member string,
	opts *yt.AddMemberOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AddMemberOptions{}
	}

	req := &rpc_proxy.TReqAddMember{
		Group:               &group,
		Member:              &member,
		MutatingOptions:     convertMutatingOptions(opts.MutatingOptions),
		PrerequisiteOptions: convertPrerequisiteOptions(opts.PrerequisiteOptions),
	}

	call := e.newCall(MethodAddMember, NewAddMemberRequest(req), nil)

	var rsp rpc_proxy.TRspAddMember
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) SetUserPassword(
	ctx context.Context,
	user string,
	newPassword string,
	currentPassword string,
	opts *yt.SetUserPasswordOptions,
) (err error) {
	return xerrors.Errorf("Unimplemented method: SetUserPassword")
}

func (e *Encoder) IssueToken(
	ctx context.Context,
	user string,
	password string,
	opts *yt.IssueTokenOptions,
) (token string, err error) {
	return "", xerrors.Errorf("Unimplemented method: IssueToken")
}

func (e *Encoder) RevokeToken(
	ctx context.Context,
	user string,
	password string,
	token string,
	opts *yt.RevokeTokenOptions,
) (err error) {
	return xerrors.Errorf("Unimplemented method: RevokeToken")
}

func (e *Encoder) ListUserTokens(
	ctx context.Context,
	user string,
	password string,
	opts *yt.ListUserTokensOptions,
) (tokens []string, err error) {
	return nil, xerrors.Errorf("Unimplemented method: ListUserTokens")
}

func (e *Encoder) WhoAmI(
	ctx context.Context,
	opts *yt.WhoAmIOptions,
) (r *yt.WhoAmIResult, err error) {
	return nil, xerrors.Errorf("Unimplemented method: WhoAmI")
}

func (e *Encoder) RemoveMember(
	ctx context.Context,
	group string,
	member string,
	opts *yt.RemoveMemberOptions,
) (err error) {
	if opts == nil {
		opts = &yt.RemoveMemberOptions{}
	}

	req := &rpc_proxy.TReqRemoveMember{
		Group:               &group,
		Member:              &member,
		MutatingOptions:     convertMutatingOptions(opts.MutatingOptions),
		PrerequisiteOptions: convertPrerequisiteOptions(opts.PrerequisiteOptions),
	}

	call := e.newCall(MethodRemoveMember, NewRemoveMemberRequest(req), nil)

	var rsp rpc_proxy.TRspRemoveMember
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) AddMaintenance(
	ctx context.Context,
	component yt.MaintenanceComponent,
	address string,
	maintenanceType yt.MaintenanceType,
	comment string,
	opts *yt.AddMaintenanceOptions,
) (response *yt.AddMaintenanceResponse, err error) {
	rpcMaintenanceComponent, err := convertMaintenanceComponent(component)
	if err != nil {
		return
	}

	rpcMaintenanceType, err := convertMaintenanceType(maintenanceType)
	if err != nil {
		return
	}

	req := &rpc_proxy.TReqAddMaintenance{
		Component: rpcMaintenanceComponent,
		Address:   &address,
		Type:      rpcMaintenanceType,
		Comment:   &comment,
	}

	call := e.newCall(MethodAddMaintenance, NewAddMaintenanceRequest(req), nil)

	var rsp rpc_proxy.TRspAddMaintenance
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	id := yt.MaintenanceID(makeGUID(rsp.Id))
	response = &yt.AddMaintenanceResponse{ID: id}

	return
}

func (e *Encoder) RemoveMaintenance(
	ctx context.Context,
	component yt.MaintenanceComponent,
	address string,
	opts *yt.RemoveMaintenanceOptions,
) (rm *yt.RemoveMaintenanceResponse, err error) {
	if opts == nil {
		opts = &yt.RemoveMaintenanceOptions{}
	}
	if err = opts.ValidateFields(); err != nil {
		return
	}

	rpcMaintenanceComponent, err := convertMaintenanceComponent(component)
	if err != nil {
		return
	}

	var rpcMaintenanceType *rpc_proxy.EMaintenanceType
	if opts.Type != nil {
		rpcMaintenanceType, err = convertMaintenanceType(*opts.Type)
		if err != nil {
			return
		}
	}

	req := &rpc_proxy.TReqRemoveMaintenance{
		Component: rpcMaintenanceComponent,
		Address:   &address,
		Ids:       convertMaintenanceIDs(opts.IDs),
		Type:      rpcMaintenanceType,
		User:      opts.User,
		Mine:      opts.Mine,
	}

	call := e.newCall(MethodRemoveMaintenance, NewRemoveMaintenanceRequest(req), nil)

	var rsp rpc_proxy.TRspRemoveMaintenance
	if err = e.Invoke(ctx, call, &rsp); err != nil {
		return
	}

	return makeRemoveMaintenanceResponse(&rsp)
}

func (e *Encoder) TransferAccountResources(
	ctx context.Context,
	srcAccount string,
	dstAccount string,
	resourceDelta any,
	opts *yt.TransferAccountResourcesOptions,
) (err error) {
	if opts == nil {
		opts = &yt.TransferAccountResourcesOptions{}
	}

	resourceDeltaBytes, err := yson.Marshal(resourceDelta)
	if err != nil {
		err = xerrors.Errorf("unable to serialize resource delta: %w", err)
		return
	}

	req := &rpc_proxy.TReqTransferAccountResources{
		SrcAccount:      &srcAccount,
		DstAccount:      &dstAccount,
		ResourceDelta:   resourceDeltaBytes,
		MutatingOptions: convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodTransferAccountResources, NewTransferAccountResourcesRequest(req), nil)

	var rsp rpc_proxy.TRspTransferAccountResources
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) TransferPoolResources(
	ctx context.Context,
	srcPool string,
	dstPool string,
	poolTree string,
	resourceDelta any,
	opts *yt.TransferPoolResourcesOptions,
) (err error) {
	if opts == nil {
		opts = &yt.TransferPoolResourcesOptions{}
	}

	resourceDeltaBytes, err := yson.Marshal(resourceDelta)
	if err != nil {
		err = xerrors.Errorf("unable to serialize resource delta: %w", err)
		return
	}

	req := &rpc_proxy.TReqTransferPoolResources{
		SrcPool:         &srcPool,
		DstPool:         &dstPool,
		PoolTree:        &poolTree,
		ResourceDelta:   resourceDeltaBytes,
		MutatingOptions: convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodTransferPoolResources, NewTransferPoolResourcesRequest(req), nil)

	var rsp rpc_proxy.TRspTransferPoolResources
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) BuildMasterSnapshots(
	ctx context.Context,
	opts *yt.BuildMasterSnapshotsOptions,
) (response *yt.BuildMasterSnapshotsResponse, err error) {
	return nil, xerrors.Errorf("Unimplemented method: BuildMasterSnapshots")
}

func (e *Encoder) BuildSnapshot(
	ctx context.Context,
	opts *yt.BuildSnapshotOptions,
) (response *yt.BuildSnapshotResponse, err error) {
	return nil, xerrors.Errorf("Unimplemented method: BuildSnapshot")
}

func (e *Encoder) CheckPermission(
	ctx context.Context,
	user string,
	permission yt.Permission,
	path ypath.YPath,
	opts *yt.CheckPermissionOptions,
) (response *yt.CheckPermissionResponse, err error) {
	permission, opts = yt.NormalizeCheckPermission(permission, opts)
	if opts == nil {
		opts = &yt.CheckPermissionOptions{}
	}

	rpcPermission, err := yt.ConvertPermissionType(&permission)
	if err != nil {
		return nil, err
	}

	req := &rpc_proxy.TReqCheckPermission{
		User:                 &user,
		Path:                 []byte(path.YPath().String()),
		Permission:           rpcPermission,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MasterReadOptions:    convertMasterReadOptions(opts.MasterReadOptions),
		Columns:              convertCheckPermissionColumns(opts.Columns),
		Vital:                opts.Vital,
	}

	call := e.newCall(MethodCheckPermission, NewCheckPermissionRequest(req), nil)

	var rsp rpc_proxy.TRspCheckPermission
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeCheckPermissionResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) CheckPermissionByACL(
	ctx context.Context,
	user string,
	permission yt.Permission,
	ACL []yt.ACE,
	opts *yt.CheckPermissionByACLOptions,
) (response *yt.CheckPermissionResponse, err error) {
	if opts == nil {
		opts = &yt.CheckPermissionByACLOptions{}
	}

	rpcPermission, err := yt.ConvertPermissionType(&permission)
	if err != nil {
		return nil, err
	}

	serializedACLBytes, err := yson.Marshal(ACL)
	if err != nil {
		return nil, err
	}
	serializedACLStr := string(serializedACLBytes)
	req := &rpc_proxy.TReqCheckPermissionByAcl{
		User:                  &user,
		Permission:            rpcPermission,
		Acl:                   &serializedACLStr,
		IgnoreMissingSubjects: &opts.IgnoreMissingSubjects,
		PrerequisiteOptions:   convertPrerequisiteOptions(opts.PrerequisiteOptions),
		MasterReadOptions:     convertMasterReadOptions(opts.MasterReadOptions),
	}

	call := e.newCall(MethodCheckPermissionByACL, NewCheckPermissionByACLRequest(req), nil)

	var rsp rpc_proxy.TRspCheckPermissionByAcl
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeCheckPermissionByACLResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) CheckOperationPermission(
	ctx context.Context,
	operationID yt.OperationID,
	user string,
	permission yt.Permission,
	opts *yt.CheckOperationPermissionOptions,
) (response *yt.CheckOperationPermissionResponse, err error) {
	if opts == nil {
		opts = &yt.CheckOperationPermissionOptions{}
	}

	rpcPermission, err := yt.ConvertPermissionType(&permission)
	if err != nil {
		return nil, err
	}

	req := &rpc_proxy.TReqCheckOperationPermission{
		User:       &user,
		Permission: rpcPermission,
		OperationIdOrAlias: &rpc_proxy.TReqCheckOperationPermission_OperationId{
			OperationId: convertGUID(guid.GUID(operationID)),
		},
	}

	call := e.newCall(MethodCheckOperationPermission, NewCheckOperationPermissionRequest(req), nil)

	var rsp rpc_proxy.TRspCheckOperationPermission
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeCheckOperationPermissionResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) DisableChunkLocations(
	ctx context.Context,
	nodeAddress string,
	locationUUIDs []guid.GUID,
	opts *yt.DisableChunkLocationsOptions,
) (response *yt.DisableChunkLocationsResponse, err error) {
	req := &rpc_proxy.TReqDisableChunkLocations{
		NodeAddress:   &nodeAddress,
		LocationUuids: convertGUIDs(locationUUIDs),
	}

	call := e.newCall(MethodDisableChunkLocations, NewDisableChunkLocationsRequest(req), nil)

	var rsp rpc_proxy.TRspDisableChunkLocations
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeDisableChunkLocationsResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) DestroyChunkLocations(
	ctx context.Context,
	nodeAddress string,
	recoverUnlinkedDisks bool,
	locationUUIDs []guid.GUID,
	opts *yt.DestroyChunkLocationsOptions,
) (response *yt.DestroyChunkLocationsResponse, err error) {
	req := &rpc_proxy.TReqDestroyChunkLocations{
		NodeAddress:          &nodeAddress,
		RecoverUnlinkedDisks: &recoverUnlinkedDisks,
		LocationUuids:        convertGUIDs(locationUUIDs),
	}

	call := e.newCall(MethodDestroyChunkLocations, NewDestroyChunkLocationsRequest(req), nil)

	var rsp rpc_proxy.TRspDestroyChunkLocations
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeDestroyChunkLocationsResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) ResurrectChunkLocations(
	ctx context.Context,
	nodeAddress string,
	locationUUIDs []guid.GUID,
	opts *yt.ResurrectChunkLocationsOptions,
) (response *yt.ResurrectChunkLocationsResponse, err error) {
	req := &rpc_proxy.TReqResurrectChunkLocations{
		NodeAddress:   &nodeAddress,
		LocationUuids: convertGUIDs(locationUUIDs),
	}

	call := e.newCall(MethodResurrectChunkLocations, NewResurrectChunkLocationsRequest(req), nil)

	var rsp rpc_proxy.TRspResurrectChunkLocations
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	response, err = makeResurrectChunkLocationsResponse(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) RequestRestart(
	ctx context.Context,
	nodeAddress string,
	opts *yt.RequestRestartOptions,
) (err error) {
	req := &rpc_proxy.TReqRequestRestart{
		NodeAddress: &nodeAddress,
	}

	call := e.newCall(MethodRequestRestart, NewRequestRestartRequest(req), nil)

	var rsp rpc_proxy.TRspRequestRestart
	err = e.Invoke(ctx, call, &rsp)

	return
}

func (e *Encoder) StartOperation(
	ctx context.Context,
	opType yt.OperationType,
	spec any,
	opts *yt.StartOperationOptions,
) (opID yt.OperationID, err error) {
	if opts == nil {
		opts = &yt.StartOperationOptions{}
	}

	operationType, err := convertOperationType(&opType)
	if err != nil {
		return
	}

	specBytes, err := yson.Marshal(spec)
	if err != nil {
		err = xerrors.Errorf("unable to serialize spec: %w", err)
		return
	}

	req := &rpc_proxy.TReqStartOperation{
		Type:                 operationType,
		Spec:                 specBytes,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodStartOperation, NewStartOperationRequest(req), nil)

	var rsp rpc_proxy.TRspStartOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	opID = yt.OperationID(makeNodeID(rsp.GetOperationId()))
	return
}

func (e *Encoder) AbortOperation(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.AbortOperationOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AbortOperationOptions{}
	}

	req := &rpc_proxy.TReqAbortOperation{
		OperationIdOrAlias: &rpc_proxy.TReqAbortOperation_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		AbortMessage: opts.AbortMessage,
	}

	call := e.newCall(MethodAbortOperation, NewAbortOperationRequest(req), nil)

	var rsp rpc_proxy.TRspAbortOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) SuspendOperation(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.SuspendOperationOptions,
) (err error) {
	if opts == nil {
		opts = &yt.SuspendOperationOptions{}
	}

	req := &rpc_proxy.TReqSuspendOperation{
		OperationIdOrAlias: &rpc_proxy.TReqSuspendOperation_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		AbortRunningJobs: &opts.AbortRunningJobs,
	}

	call := e.newCall(MethodSuspendOperation, NewSuspendOperationRequest(req), nil)

	var rsp rpc_proxy.TRspSuspendOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) ResumeOperation(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.ResumeOperationOptions,
) (err error) {
	req := &rpc_proxy.TReqResumeOperation{
		OperationIdOrAlias: &rpc_proxy.TReqResumeOperation_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
	}

	call := e.newCall(MethodResumeOperation, NewResumeOperationRequest(req), nil)

	var rsp rpc_proxy.TRspResumeOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) CompleteOperation(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.CompleteOperationOptions,
) (err error) {
	req := &rpc_proxy.TReqCompleteOperation{
		OperationIdOrAlias: &rpc_proxy.TReqCompleteOperation_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
	}

	call := e.newCall(MethodCompleteOperation, NewCompleteOperationRequest(req), nil)

	var rsp rpc_proxy.TRspCompleteOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) UpdateOperationParameters(
	ctx context.Context,
	opID yt.OperationID,
	params any,
	opts *yt.UpdateOperationParametersOptions,
) (err error) {
	paramsBytes, err := yson.Marshal(params)
	if err != nil {
		err = xerrors.Errorf("unable to serialize params: %w", err)
		return
	}

	req := &rpc_proxy.TReqUpdateOperationParameters{
		OperationIdOrAlias: &rpc_proxy.TReqUpdateOperationParameters_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		Parameters: paramsBytes,
	}

	call := e.newCall(MethodUpdateOperationParameters, NewUpdateOperationParametersRequest(req), nil)

	var rsp rpc_proxy.TRspUpdateOperationParameters
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) getOperation(
	ctx context.Context,
	req *rpc_proxy.TReqGetOperation,
) (status *yt.OperationStatus, err error) {
	call := e.newCall(MethodGetOperation, NewGetOperationRequest(req), nil)

	var rsp rpc_proxy.TRspGetOperation
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	status = &yt.OperationStatus{}
	if err := yson.Unmarshal(rsp.Meta, status); err != nil {
		return nil, err
	}
	return
}

func (e *Encoder) GetOperation(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.GetOperationOptions,
) (status *yt.OperationStatus, err error) {
	if opts == nil {
		opts = &yt.GetOperationOptions{}
	}

	req := &rpc_proxy.TReqGetOperation{
		OperationIdOrAlias: &rpc_proxy.TReqGetOperation_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		// COMPAT(max42): after 22.3 is everywhere, drop legacy field.
		LegacyAttributes:          opts.Attributes,
		Attributes:                convertAttributeFilter(opts.Attributes),
		IncludeRuntime:            opts.IncludeRuntime,
		MaximumCypressProgressAge: nil, // todo
		MasterReadOptions:         convertMasterReadOptions(opts.MasterReadOptions),
	}

	return e.getOperation(ctx, req)
}

func (e *Encoder) GetOperationByAlias(
	ctx context.Context,
	alias string,
	opts *yt.GetOperationOptions,
) (status *yt.OperationStatus, err error) {
	if opts == nil {
		opts = &yt.GetOperationOptions{}
	}

	req := &rpc_proxy.TReqGetOperation{
		OperationIdOrAlias: &rpc_proxy.TReqGetOperation_OperationAlias{
			OperationAlias: alias,
		},
		// COMPAT(max42): after 22.3 is everywhere, drop legacy field.
		LegacyAttributes:          opts.Attributes,
		Attributes:                convertAttributeFilter(opts.Attributes),
		IncludeRuntime:            opts.IncludeRuntime,
		MaximumCypressProgressAge: nil, // todo
		MasterReadOptions:         convertMasterReadOptions(opts.MasterReadOptions),
	}
	return e.getOperation(ctx, req)
}

func (e *Encoder) ListOperations(
	ctx context.Context,
	opts *yt.ListOperationsOptions,
) (operations *yt.ListOperationsResult, err error) {
	if opts == nil {
		opts = &yt.ListOperationsOptions{}
	}

	opState, err := convertOperationState(opts.State)
	if err != nil {
		return nil, err
	}

	opType, err := convertOperationType(opts.Type)
	if err != nil {
		return nil, err
	}

	var limit *uint64
	if opts.Limit != nil {
		limit = ptr.Uint64(uint64(*opts.Limit))
	}

	req := &rpc_proxy.TReqListOperations{
		FromTime:               convertTime(opts.FromTime),
		ToTime:                 convertTime(opts.ToTime),
		CursorTime:             convertTime(opts.Cursor),
		CursorDirection:        convertOperationSortDirection(opts.CursorDirection),
		UserFilter:             opts.User,
		StateFilter:            opState,
		TypeFilter:             opType,
		SubstrFilter:           opts.Filter,
		Pool:                   opts.Pool,
		PoolTree:               opts.PoolTree,
		IncludeArchive:         opts.IncludeArchive,
		IncludeCounters:        nil, // todo
		Limit:                  limit,
		Attributes:             convertAttributeFilter(opts.Attributes),
		AccessFilter:           nil, // todo
		ArchiveFetchingTimeout: nil, // todo
		MasterReadOptions:      convertMasterReadOptions(opts.MasterReadOptions),
	}

	call := e.newCall(MethodListOperations, NewListOperationsRequest(req), nil)

	var rsp rpc_proxy.TRspListOperations
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	operations, err = makeListOperationsResult(rsp.Result)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) ListJobs(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.ListJobsOptions,
) (r *yt.ListJobsResult, err error) {
	if opts == nil {
		opts = &yt.ListJobsOptions{}
	}

	jobType, err := convertJobType(opts.JobType)
	if err != nil {
		return nil, err
	}

	jobState, err := convertJobState(opts.JobState)
	if err != nil {
		return nil, err
	}

	sortOrder, err := convertJobSortOrder(opts.SortOrder)
	if err != nil {
		return nil, err
	}

	var limit *int64
	if opts.Limit != nil {
		limit = ptr.Int64(int64(*opts.Limit))
	}

	var offset *int64
	if opts.Offset != nil {
		offset = ptr.Int64(int64(*opts.Offset))
	}

	dataSource, err := convertDataSource(opts.DataSource)
	if err != nil {
		return nil, err
	}

	req := &rpc_proxy.TReqListJobs{
		OperationIdOrAlias: &rpc_proxy.TReqListJobs_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		Type:                        jobType,
		State:                       jobState,
		Address:                     opts.Address,
		WithStderr:                  opts.WithStderr,
		WithFailContext:             opts.WithFailContext,
		WithMonitoringDescriptor:    opts.WithMonitoringDescriptor,
		WithInterruptionInfo:        opts.WithInterruptionInfo,
		Attributes:                  convertAttributeFilter(opts.Attributes),
		WithSpec:                    opts.WithSpec,
		SortField:                   nil, // todo
		SortOrder:                   sortOrder,
		Limit:                       limit,
		Offset:                      offset,
		IncludeCypress:              nil, // todo
		IncludeControllerAgent:      nil, // todo
		IncludeArchive:              nil, // todo
		DataSource:                  dataSource,
		RunningJobsLookbehindPeriod: nil, // todo
		JobCompetitionId:            nil, // todo
		WithCompetitors:             nil, // todo
		TaskName:                    nil, // todo
		MasterReadOptions:           nil, // todo
	}

	call := e.newCall(MethodListJobs, NewListJobsRequest(req), nil)

	var rsp rpc_proxy.TRspListJobs
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	r, err = makeListJobsResult(rsp.Result)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) GetJob(
	ctx context.Context,
	opID yt.OperationID,
	jobID yt.JobID,
	opts *yt.GetJobOptions,
) (r *yt.JobStatus, err error) {
	if opts == nil {
		opts = &yt.GetJobOptions{}
	}

	req := &rpc_proxy.TReqGetJob{
		OperationIdOrAlias: &rpc_proxy.TReqGetJob_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
		JobId:      convertGUID(guid.GUID(jobID)),
		Attributes: convertAttributeFilter(opts.Attributes),
	}

	call := e.newCall(MethodGetJob, NewGetJobRequest(req), nil)

	var rsp rpc_proxy.TRspGetJob
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	r, err = makeGetJobResult(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	if r != nil {
		r.ID = jobID
	}
	return
}

func (e *Encoder) GetJobStderr(
	ctx context.Context,
	opID yt.OperationID,
	jobID yt.JobID,
	opts *yt.GetJobStderrOptions,
) (r []byte, err error) {
	return nil, xerrors.New("implement me")
}

func (e *Encoder) ListOperationEvents(
	ctx context.Context,
	opID yt.OperationID,
	opts *yt.ListOperationEventsOptions,
) (r *yt.ListOperationEventsResult, err error) {
	if opts == nil {
		opts = &yt.ListOperationEventsOptions{}
	}

	req := &rpc_proxy.TReqListOperationEvents{
		OperationIdOrAlias: &rpc_proxy.TReqListOperationEvents_OperationId{
			OperationId: convertGUID(guid.GUID(opID)),
		},
	}

	eventType, err := convertOperationEventType(opts.EventType)
	if err != nil {
		return nil, xerrors.Errorf("unable to convert operation event type: %w", err)
	}
	req.EventType = eventType

	if opts.Limit != nil {
		req.Limit = opts.Limit
	}

	call := e.newCall(MethodListOperationEvents, NewListOperationEventsRequest(req), nil)

	var rsp rpc_proxy.TRspListOperationEvents
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	r, err = makeListOperationEventsResult(&rsp)
	if err != nil {
		return nil, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) LockNode(
	ctx context.Context,
	path ypath.YPath,
	mode yt.LockMode,
	opts *yt.LockNodeOptions,
) (lr yt.LockResult, err error) {
	if opts == nil {
		opts = &yt.LockNodeOptions{}
	}

	lockMode, err := convertLockMode(mode)
	if err != nil {
		return yt.LockResult{}, err
	}

	req := &rpc_proxy.TReqLockNode{
		Path:                 []byte(path.YPath().String()),
		Mode:                 ptr.Int32(int32(lockMode)),
		Waitable:             &opts.Waitable,
		ChildKey:             opts.ChildKey,
		AttributeKey:         opts.AttributeKey,
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  nil, // todo
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodLockNode, NewLockNodeRequest(req), nil)

	var rsp rpc_proxy.TRspLockNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	lr, err = makeLockNodeResult(&rsp)
	if err != nil {
		return yt.LockResult{}, xerrors.Errorf("unable to deserialize response: %w", err)
	}

	return
}

func (e *Encoder) UnlockNode(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.UnlockNodeOptions,
) (err error) {
	if opts == nil {
		opts = &yt.UnlockNodeOptions{}
	}

	req := &rpc_proxy.TReqUnlockNode{
		Path:                 []byte(path.YPath().String()),
		TransactionalOptions: convertTransactionOptions(opts.TransactionOptions),
		PrerequisiteOptions:  nil, // todo
		MutatingOptions:      convertMutatingOptions(opts.MutatingOptions),
	}

	call := e.newCall(MethodUnlockNode, NewUnlockNodeRequest(req), nil)

	var rsp rpc_proxy.TRspUnlockNode
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	return
}

func (e *Encoder) GenerateTimestamp(
	ctx context.Context,
	opts *yt.GenerateTimestampOptions,
) (ts yt.Timestamp, err error) {
	req := &rpc_proxy.TReqGenerateTimestamps{
		Count: nil, // todo
	}
	if e.ClockClusterTag != 0 {
		req.ClockClusterTag = ptr.Int32(int32(e.ClockClusterTag))
	}

	call := e.newCall(MethodGenerateTimestamps, NewGenerateTimestampRequest(req), nil)

	var rsp rpc_proxy.TRspGenerateTimestamps
	err = e.Invoke(ctx, call, &rsp)
	if err != nil {
		return
	}

	ts = yt.Timestamp(rsp.GetTimestamp())
	return
}

func (e *Encoder) LocateSkynetShare(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.LocateSkynetShareOptions,
) (l yt.ShareLocation, err error) {
	return yt.ShareLocation{}, xerrors.New("implement me")
}

func (e *Encoder) GetInSyncReplicas(
	ctx context.Context,
	path ypath.Path,
	ts yt.Timestamp,
	keys []any,
	opts *yt.GetInSyncReplicasOptions,
) (ids []yt.NodeID, err error) {
	attachments, descriptor, err := encodeToWire(keys)
	if err != nil {
		err = xerrors.Errorf("unable to encode request into wire format: %w", err)
		return
	}

	req := &rpc_proxy.TReqGetInSyncReplicas{
		Path:             []byte(path.YPath().String()),
		Timestamp:        convertTimestamp(&ts),
		RowsetDescriptor: descriptor,
	}

	call := e.newCall(MethodGetInSyncReplicas, NewGetInSyncReplicasRequest(req), attachments)

	var rsp rpc_proxy.TRspGetInSyncReplicas
	if err := e.Invoke(ctx, call, &rsp); err != nil {
		return nil, err
	}

	for _, id := range rsp.GetReplicaIds() {
		ids = append(ids, makeNodeID(id))
	}

	return ids, nil
}

func (e *Encoder) StartQuery(
	ctx context.Context,
	engine yt.QueryEngine,
	query string,
	options *yt.StartQueryOptions,
) (id yt.QueryID, err error) {
	err = xerrors.New("method StartQuery is not implemented")
	return
}

func (e *Encoder) AbortQuery(
	ctx context.Context,
	id yt.QueryID,
	options *yt.AbortQueryOptions,
) (err error) {
	err = xerrors.New("method AbortQuery is not implemented")
	return
}

func (e *Encoder) GetQuery(
	ctx context.Context,
	id yt.QueryID,
	options *yt.GetQueryOptions,
) (query *yt.Query, err error) {
	err = xerrors.New("method GetQuery is not implemented")
	return
}

func (e *Encoder) ListQueries(
	ctx context.Context,
	options *yt.ListQueriesOptions,
) (result *yt.ListQueriesResult, err error) {
	err = xerrors.New("method ListQueries is not implemented")
	return
}

func (e *Encoder) GetQueryResult(
	ctx context.Context,
	id yt.QueryID,
	resultIndex int64,
	options *yt.GetQueryResultOptions,
) (rm *yt.QueryResult, err error) {
	err = xerrors.New("method GetQueryResult is not implemented")
	return
}

func (e *Encoder) ReadQueryResult(
	ctx context.Context,
	id yt.QueryID,
	resultIndex int64,
	options *yt.ReadQueryResultOptions,
) (r yt.TableReader, err error) {
	err = xerrors.New("method ReadQueryResult is not implemented")
	return
}

func (e *Encoder) AlterQuery(
	ctx context.Context,
	id yt.QueryID,
	options *yt.AlterQueryOptions,
) (err error) {
	err = xerrors.New("method AlterQuery is not implemented")
	return
}

func (e *Encoder) NewBatchRequest() (req yt.BatchRequest, err error) {
	err = xerrors.New("method NewBatchRequest is not implemented")
	return
}
