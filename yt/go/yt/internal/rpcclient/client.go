package rpcclient

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/golang/protobuf/proto"
	"github.com/opentracing/opentracing-go"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/ctxlog"
	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/proto/client/api/rpc_proxy"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/internal"
	"go.ytsaurus.tech/yt/go/yterrors"
)

var _ yt.Client = (*client)(nil)

type client struct {
	Encoder

	conf        *yt.Config
	clusterURL  yt.ClusterURL
	credentials yt.Credentials

	log    log.Structured
	tracer opentracing.Tracer

	// httpClient is used to retrieve available proxies.
	httpClient *http.Client
	proxySet   *internal.ProxySet

	transport transport
	stop      *internal.StopGroup
}

type transport interface {
	Send(ctx context.Context, addr string, call *Call, rsp proto.Message, creds yt.Credentials) ([][]byte, error)
	Discard(addr string)
	// ProxyType is the type= value for discover_proxies ("rpc" or "grpc").
	ProxyType() string
	Stop()
}

var _ ConnDiscarder = (transport)(nil)

type transportFactory func(c *client, httpTransport *http.Transport) transport

func BuildHTTPClient(c *yt.Config) (*http.Client, error) {
	if c.HTTPClient != nil {
		return c.HTTPClient, nil
	}

	certPool, err := internal.NewCertPool()
	if err != nil {
		return nil, err
	}

	tlsConfig := tls.Config{
		RootCAs: certPool,
	}

	network := c.GetIPVersion().Network()
	dialer := &net.Dialer{}

	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
				return dialer.DialContext(ctx, network, addr)
			},

			MaxIdleConns:        0,
			MaxIdleConnsPerHost: 100,
			MaxConnsPerHost:     100,
			IdleConnTimeout:     30 * time.Second,

			TLSHandshakeTimeout: 10 * time.Second,
			TLSClientConfig:     &tlsConfig,
		},
		Timeout: 60 * time.Second,
	}

	return httpClient, nil
}

func NewClient(conf *yt.Config) (*client, error) {
	return newClient(conf, os.Hostname, func(c *client, ht *http.Transport) transport {
		return newBusTransport(c, ht)
	})
}

func NewGRPCClient(conf *yt.Config) (*client, error) {
	if conf.UseTVMOnlyEndpoint {
		return nil, xerrors.New("gRPC client does not support UseTVMOnlyEndpoint: there is no TVM-only gRPC proxy port")
	}
	return newClient(conf, os.Hostname, func(c *client, ht *http.Transport) transport {
		return newGRPCTransport(c, ht)
	})
}

func newClient(
	conf *yt.Config,
	getLocalHostName func() (string, error),
	newTransport transportFactory,
) (*client, error) {
	clusterURL, err := conf.GetClusterURL()
	if err != nil {
		return nil, err
	}

	var priorityProvider internal.ProxyPriorityProvider
	var localHostName, localCluster string
	switch conf.RPCProxyPriorityStrategy {
	case yt.RPCProxyPriorityStrategyNone:
	case yt.RPCProxyPriorityStrategyPreferLocal:
		localHostName, err = getLocalHostName()
		if err != nil {
			return nil, xerrors.Errorf("failed to get local host name: %w", err)
		}
		priorityProvider, localCluster = internal.NewYPClusterProxyPriorityProvider(localHostName)
	default:
		return nil, xerrors.Errorf("unsupported RPC proxy priority strategy: %d", conf.RPCProxyPriorityStrategy)
	}
	if conf.RPCProxyMinPeerCountForPriorityAwareness < 0 {
		return nil, xerrors.Errorf("RPC proxy minimum peer count for priority awareness must be non-negative")
	}
	if conf.RPCProxyMinPeerCountForPriorityAwareness > internal.DefaultActiveSetSize {
		return nil, xerrors.Errorf(
			"RPC proxy minimum peer count for priority awareness cannot exceed active set size: %d > %d",
			conf.RPCProxyMinPeerCountForPriorityAwareness,
			internal.DefaultActiveSetSize,
		)
	}

	c := &client{
		conf:       conf,
		clusterURL: clusterURL,
		log:        conf.GetLogger(),
		tracer:     conf.GetTracer(),
		stop:       internal.NewStopGroup(),
	}

	c.httpClient, err = BuildHTTPClient(conf)
	if err != nil {
		return nil, err
	}

	httpTransport, ok := c.httpClient.Transport.(*http.Transport)
	if !ok {
		return nil, xerrors.Errorf("expected *http.Transport, got %T: rpc client does not support other transports", c.httpClient.Transport)
	}

	if conf.Credentials != nil {
		c.credentials = conf.Credentials
	} else if token := conf.GetToken(); token != "" {
		c.credentials = &yt.TokenCredentials{Token: token}
	}

	c.proxySet = &internal.ProxySet{
		UpdateFn:                         c.listProxies,
		PriorityProvider:                 priorityProvider,
		MinPeerCountForPriorityAwareness: conf.RPCProxyMinPeerCountForPriorityAwareness,
		EnablePowerOfTwoChoicesStrategy:  conf.EnableRPCProxyPowerOfTwoChoicesStrategy,
	}
	c.transport = newTransport(c, httpTransport)

	c.Encoder.ClockClusterTag = conf.ClockClusterTag
	c.Encoder.StartCall = c.startCall
	c.Encoder.Invoke = c.invoke
	c.Encoder.InvokeInTx = c.invokeInTx
	c.Encoder.InvokeReadRow = c.doReadRow
	c.Encoder.InvokeMultiLookup = c.doMultiLookup

	proxyBouncer := &ProxyBouncer{Log: c.log, ProxySet: c.proxySet, ConnPool: c.transport}
	requestLogger := &LoggingInterceptor{Structured: c.log}
	requestTracer := &TracingInterceptor{Tracer: c.tracer}
	mutationRetrier := &MutationRetrier{Log: c.log}
	readRetrier := &Retrier{RequestTimeout: conf.GetLightRequestTimeout(), Log: c.log}
	errorWrapper := &ErrorWrapper{}

	c.Encoder.Invoke = c.Encoder.Invoke.
		Wrap(proxyBouncer.Intercept).
		Wrap(requestLogger.Intercept).
		Wrap(requestTracer.Intercept).
		Wrap(mutationRetrier.Intercept).
		Wrap(readRetrier.Intercept).
		Wrap(errorWrapper.Intercept)

	c.Encoder.InvokeInTx = c.Encoder.InvokeInTx.
		Wrap(readRetrier.InterceptInTx)

	if conf.RPCProxyPriorityStrategy == yt.RPCProxyPriorityStrategyPreferLocal {
		c.log.Info("RPC proxy priority configured",
			log.String("hostname", localHostName),
			log.String("yp_cluster", localCluster))
	}

	return c, nil
}

func (c *client) doReadRow(
	ctx context.Context,
	call *Call,
	rsp ProtoRowset,
) (yt.TableReader, error) {
	err := c.Invoke(ctx, call, rsp)
	if err != nil {
		return nil, err
	}

	rows, err := decodeFromWire(call.rspAttachments)
	if err != nil {
		err := xerrors.Errorf("unable to decode response from wire format: %w", err)
		return nil, err
	}

	return newTableReader(rows, rsp.GetRowsetDescriptor())
}

func (c *client) doMultiLookup(
	ctx context.Context,
	call *Call,
	rsp ProtoMultiLookupResp,
) ([]yt.TableReader, error) {
	err := c.Invoke(ctx, call, rsp)
	if err != nil {
		return nil, err
	}

	readers := make([]yt.TableReader, len(rsp.GetSubresponses()))
	attachmentOffset := 0

	defer func() {
		if err != nil {
			for _, reader := range readers {
				if reader != nil {
					_ = reader.Close()
				}
			}
		}
	}()

	for i, subresponse := range rsp.GetSubresponses() {
		attachmentCount := int(subresponse.GetAttachmentCount())
		subAttachments := call.rspAttachments[attachmentOffset : attachmentOffset+attachmentCount]
		attachmentOffset += attachmentCount

		rows, err := decodeFromWire(subAttachments)
		if err != nil {
			return nil, xerrors.Errorf("unable to decode subresponse %d from wire format: %w", i, err)
		}

		reader, err := newTableReader(rows, subresponse.GetRowsetDescriptor())
		if err != nil {
			return nil, xerrors.Errorf("unable to create table reader for subresponse %d: %w", i, err)
		}

		if unavailable := subresponse.GetUnavailableKeyIndexes(); len(unavailable) > 0 {
			reader.partialErr = &yterrors.PartialResultError{
				UnavailableKeyIndexes: append([]int32(nil), unavailable...),
			}
		}

		readers[i] = reader
	}

	return readers, nil
}

func (c *client) invoke(
	ctx context.Context,
	call *Call,
	rsp proto.Message,
) error {
	attachments, err := c.invokeRaw(ctx, call, rsp)
	call.rspAttachments = attachments
	return err
}

func (c *client) invokeRaw(
	ctx context.Context,
	call *Call,
	rsp proto.Message,
) ([][]byte, error) {
	addr := call.RequestedProxy
	if addr == "" {
		var err error
		addr, err = c.pickRPCProxy(ctx)
		if err != nil {
			return nil, err
		}
	}
	call.SelectedProxy = addr

	credentials, err := c.requestCredentials(ctx)
	if err != nil {
		return nil, err
	}

	ctxlog.Debug(ctx, c.log.Logger(), "sending RPC request",
		log.String("proxy", call.SelectedProxy),
		log.String("request_id", call.CallID.String()),
	)

	start := time.Now()
	attachments, err := func() ([][]byte, error) {
		c.proxySet.IncrementInflightRequestCount(addr)
		defer c.proxySet.DecrementInflightRequestCount(addr)

		return c.transport.Send(ctx, addr, call, rsp, credentials)
	}()
	duration := time.Since(start)

	ctxlog.Debug(ctx, c.log.Logger(), "received RPC response",
		log.String("proxy", call.SelectedProxy),
		log.String("request_id", call.CallID.String()),
		log.Bool("ok", err == nil),
		log.Duration("duration", duration))

	return attachments, err
}

type requestWithTransactionalOptions interface {
	GetTransactionalOptions() *rpc_proxy.TTransactionalOptions
}

func (c *client) invokeInTx(
	ctx context.Context,
	call *Call,
	rsp proto.Message,
) error {
	req, ok := call.Req.(requestWithTransactionalOptions)
	if !ok {
		panic("invokeInTx: req must implement TransactionalRequest")
	}

	var txOpts *yt.TransactionOptions
	if req.GetTransactionalOptions() != nil {
		protoTxOpts := req.GetTransactionalOptions()
		txOpts = &yt.TransactionOptions{}
		if protoTxOpts.GetTransactionId() != nil {
			txOpts.TransactionID = yt.TxID(misc.NewGUIDFromProto(protoTxOpts.GetTransactionId()))
		}
		txOpts.Ping = protoTxOpts.GetPing()
		txOpts.PingAncestors = protoTxOpts.GetPingAncestors()
		txOpts.SuppressTransactionCoordinatorSync = protoTxOpts.GetSuppressTransactionCoordinatorSync()
		txOpts.SuppressUpstreamSync = protoTxOpts.GetSuppressUpstreamSync()
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tx, err := c.BeginTx(ctx, &yt.StartTxOptions{TransactionOptions: txOpts})
	if err != nil {
		return err
	}

	commandCall := *call
	commandCall.DisableRetries = true
	if err := tx.(*TxInterceptor).Invoke(ctx, &commandCall, rsp); err != nil {
		return err
	}
	call.rspAttachments = commandCall.rspAttachments

	if err := tx.Commit(); err != nil {
		return err
	}

	return nil
}

func (c *client) requestCredentials(ctx context.Context) (yt.Credentials, error) {
	if creds := yt.ContextCredentials(ctx); creds != nil {
		return creds, nil
	}

	// Check for general credentials provider first.
	if c.conf.CredentialsProviderFn != nil {
		credentials, err := c.conf.CredentialsProviderFn(ctx)
		if err != nil {
			return nil, err
		}
		return credentials, nil
	}

	// Fallback to TVM for backward compatibility.
	if c.conf.TVMFn != nil {
		ticket, err := c.conf.TVMFn(ctx)
		if err != nil {
			return nil, err
		}

		credentials := &yt.ServiceTicketCredentials{Ticket: ticket}
		return credentials, nil
	}

	return c.credentials, nil
}

func (c *client) Stop() {
	c.transport.Stop()
	c.stop.Stop()
	c.httpClient.CloseIdleConnections()
}

func (c *client) startCall() *Call {
	bf := backoff.NewExponentialBackOff()
	bf.MaxElapsedTime = c.conf.GetLightRequestTimeout()
	return &Call{
		Backoff:    bf,
		FixedProxy: c.conf.RPCProxy != "",
	}
}

// LockRows wraps encoder's implementation with transaction.
func (c *client) LockRows(
	ctx context.Context,
	path ypath.Path,
	locks []string,
	lockType yt.LockType,
	keys []any,
	opts *yt.LockRowsOptions,
) (err error) {
	if err := validateLockRows(path, locks); err != nil {
		return err
	}

	if opts == nil {
		opts = &yt.LockRowsOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	var zero yt.TxID
	if opts.TransactionID != zero {
		return yterrors.Err("external transactions are not supported by LockRows",
			yterrors.Attr("path", path.String()),
			yterrors.Attr("method", "lock_rows"))
	}

	if len(keys) == 0 {
		return nil
	}

	tx, err := c.BeginTabletTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()

	err = tx.LockRows(ctx, path, locks, lockType, keys, opts)
	if err != nil {
		return err
	}

	return tx.Commit()
}

type rowBatch struct {
	rows        []any
	rowCount    int
	attachments [][]byte
	descriptor  *rpc_proxy.TRowsetDescriptor
}

func (b *rowBatch) Write(row any) error {
	b.rows = append(b.rows, row)
	b.rowCount++
	return nil
}

func (b *rowBatch) Commit() error {
	if len(b.rows) == 0 {
		return nil
	}

	var err error
	b.attachments, b.descriptor, err = encodeToWire(b.rows)
	b.rows = nil
	return err
}

func (b *rowBatch) Rollback() error {
	return nil
}

func (b *rowBatch) Len() int {
	var l int
	for _, b := range b.attachments {
		l += len(b)
	}
	return l
}

func (b *rowBatch) Batch() yt.RowBatch {
	if b.rows != nil {
		panic("reading unfinished batch")
	}

	return b
}

func (c *client) NewRowBatchWriter() yt.RowBatchWriter {
	return &rowBatch{}
}

func buildBatch(rows []any) (yt.RowBatch, error) {
	var b rowBatch
	if len(rows) == 0 {
		return &b, nil
	}

	var err error
	b.attachments, b.descriptor, err = encodeToWire(rows)
	b.rowCount = len(rows)
	return &b, err
}

// PushQueueProducer wraps encoder's implementation with transaction.
func (c *client) PushQueueProducer(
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

	return c.PushQueueProducerBatch(ctx, producerPath, queuePath, sessionID, epoch, batch, opts)
}

func (c *client) PushQueueProducerBatch(
	ctx context.Context,
	producerPath ypath.Path,
	queuePath ypath.Path,
	sessionID string,
	epoch int64,
	rowBatch yt.RowBatch,
	opts *yt.PushQueueProducerOptions,
) (result *yt.PushQueueProducerResult, err error) {
	if opts == nil {
		opts = &yt.PushQueueProducerOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	var zero yt.TxID
	if opts.TransactionID != zero {
		return c.Encoder.PushQueueProducerBatch(ctx, producerPath, queuePath, sessionID, epoch, rowBatch, opts)
	}

	tx, err := c.BeginTabletTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Abort()

	result, err = tx.PushQueueProducerBatch(ctx, producerPath, queuePath, sessionID, epoch, rowBatch, opts)
	if err != nil {
		return result, err
	}

	return result, tx.Commit()
}

func (c *client) PullQueueConsumer(
	ctx context.Context,
	consumerPath ypath.Path,
	queuePath ypath.Path,
	opts *yt.PullQueueConsumerOptions,
) (r yt.TableReader, result *yt.PullQueueConsumerResult, err error) {
	return c.Encoder.PullQueueConsumer(ctx, consumerPath, queuePath, opts)
}

func (c *client) AdvanceQueueConsumer(
	ctx context.Context,
	consumerPath ypath.Path,
	queuePath ypath.Path,
	opts *yt.AdvanceQueueConsumerOptions,
) (err error) {
	if opts == nil {
		opts = &yt.AdvanceQueueConsumerOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	var zero yt.TxID
	if opts.TransactionID != zero {
		return c.Encoder.AdvanceQueueConsumer(ctx, consumerPath, queuePath, opts)
	}

	tx, err := c.BeginTabletTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()

	err = tx.AdvanceQueueConsumer(ctx, consumerPath, queuePath, opts)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func (c *client) RegisterQueueConsumer(
	ctx context.Context,
	queuePath ypath.Path,
	consumerPath ypath.Path,
	opts *yt.RegisterQueueConsumerOptions,
) error {
	return c.Encoder.RegisterQueueConsumer(ctx, queuePath, consumerPath, opts)
}

func (c *client) UnregisterQueueConsumer(
	ctx context.Context,
	queuePath ypath.Path,
	consumerPath ypath.Path,
	opts *yt.UnregisterQueueConsumerOptions,
) error {
	return c.Encoder.UnregisterQueueConsumer(ctx, queuePath, consumerPath, opts)
}

// InsertRows wraps encoder's implementation with transaction.
func (c *client) InsertRows(
	ctx context.Context,
	path ypath.Path,
	rows []any,
	opts *yt.InsertRowsOptions,
) (err error) {
	if len(rows) == 0 {
		return nil
	}

	batch, err := buildBatch(rows)
	if err != nil {
		return err
	}

	return c.InsertRowBatch(ctx, path, batch, opts)
}

func (c *client) InsertRowBatch(
	ctx context.Context,
	path ypath.Path,
	rowBatch yt.RowBatch,
	opts *yt.InsertRowsOptions,
) (err error) {
	if opts == nil {
		opts = &yt.InsertRowsOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	var zero yt.TxID
	if opts.TransactionID != zero {
		return c.Encoder.InsertRowBatch(ctx, path, rowBatch, opts)
	}

	tx, err := c.BeginTabletTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()

	err = tx.InsertRowBatch(ctx, path, rowBatch, opts)
	if err != nil {
		return err
	}

	return tx.Commit()
}

// DeleteRows wraps encoder's implementation with transaction.
func (c *client) DeleteRows(
	ctx context.Context,
	path ypath.Path,
	keys []any,
	opts *yt.DeleteRowsOptions,
) (err error) {
	if opts == nil {
		opts = &yt.DeleteRowsOptions{}
	}
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}

	if len(keys) == 0 {
		return nil
	}

	var zero yt.TxID
	if opts.TransactionID != zero {
		return c.Encoder.DeleteRows(ctx, path, keys, opts)
	}

	tx, err := c.BeginTabletTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()

	err = tx.DeleteRows(ctx, path, keys, opts)
	if err != nil {
		return err
	}

	return tx.Commit()
}
