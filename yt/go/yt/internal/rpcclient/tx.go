package rpcclient

import (
	"context"
	"time"

	"github.com/golang/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/internal"
	"go.ytsaurus.tech/yt/go/yt/internal/smartreader"
)

func (c *client) BeginTx(
	ctx context.Context,
	opts *yt.StartTxOptions,
) (tx yt.Tx, err error) {
	return BeginTx(ctx, c.Encoder, c.log, c.stop, c.conf, opts)
}

func (c *client) AttachTx(
	ctx context.Context,
	txID yt.TxID,
	opts *yt.AttachTxOptions,
) (tx yt.Tx, err error) {
	return AttachTx(ctx, c.Encoder, c.log, c.stop, c.conf, txID, opts)
}

func (c *client) Concatenate(
	ctx context.Context,
	sources []ypath.YPath,
	destination ypath.YPath,
	opts *yt.ConcatenateOptions,
) (err error) {
	return internal.Concatenate(ctx, &c.Encoder, c.BeginTx, sources, destination, opts)
}

var _ yt.Tx = (*TxInterceptor)(nil)

type TxInterceptor struct {
	Encoder

	Client Encoder

	log    log.Structured
	config *yt.Config
	pinger *internal.Pinger
}

func BeginTx(
	ctx context.Context,
	e Encoder,
	log log.Structured,
	stop *internal.StopGroup,
	config *yt.Config,
	opts *yt.StartTxOptions,
) (yt.Tx, error) {
	opts = internal.CopyStartTxOptions(opts)
	if opts.Timeout == nil {
		txTimeout := yson.Duration(config.GetTxTimeout())
		opts.Timeout = &txTimeout
	}

	txID, err := e.StartTx(ctx, opts)
	if err != nil {
		return nil, err
	}

	pingOpts := &yt.PingTxOptions{TransactionOptions: opts.TransactionOptions}
	if pingOpts.TransactionOptions != nil {
		pingOpts.TransactionID = yt.TxID{}
	}

	tx, err := newTx(ctx, e, log, stop, config, txID, time.Duration(*opts.Timeout), pingOpts)
	if err != nil {
		return nil, err
	}

	if !stop.TryAdd() {
		// In this rare event, leave tx running on the master.
		return nil, xerrors.New("client is stopped")
	}

	go tx.pinger.Run()

	return tx, nil
}

func AttachTx(
	ctx context.Context,
	e Encoder,
	log log.Structured,
	stop *internal.StopGroup,
	config *yt.Config,
	txID yt.TxID,
	opts *yt.AttachTxOptions,
) (yt.Tx, error) {
	if opts == nil {
		opts = &yt.AttachTxOptions{}
	}

	tx, err := newTx(ctx, e, log, stop, config, txID, config.GetTxTimeout(), nil)
	if err != nil {
		return nil, err
	}

	if opts.AutoPingable {
		if !stop.TryAdd() {
			// In this rare event, leave tx running on the master.
			return nil, xerrors.New("client is stopped")
		}
		go tx.pinger.Run()
	}

	return tx, nil
}

func newTx(
	ctx context.Context,
	e Encoder,
	log log.Structured,
	stop *internal.StopGroup,
	config *yt.Config,
	txID yt.TxID,
	txTimeout time.Duration,
	pingOpts *yt.PingTxOptions,
) (*TxInterceptor, error) {
	tx := &TxInterceptor{
		Encoder: e,
		Client:  e,
		log:     log,
		config:  config,
		pinger:  internal.NewPinger(ctx, &e, txID, txTimeout, config.GetTxPingPeriod(), stop, pingOpts),
	}

	tx.Encoder.Invoke = tx.Encoder.Invoke.Wrap(tx.Intercept)
	tx.Encoder.InvokeInTx = tx.Encoder.InvokeInTx.Wrap(tx.Intercept)
	tx.Encoder.InvokeStream = tx.Encoder.InvokeStream.Wrap(tx.Intercept)
	tx.Encoder.InvokeReadRow = tx.Encoder.InvokeReadRow.Wrap(tx.ReadRow)
	tx.Encoder.InvokeMultiLookup = tx.Encoder.InvokeMultiLookup.Wrap(tx.MultiLookup)

	return tx, nil
}

func (t *TxInterceptor) ID() yt.TxID {
	return t.pinger.ID()
}

func (t *TxInterceptor) Finished() <-chan struct{} {
	return t.pinger.Finished()
}

func (t *TxInterceptor) BeginTx(
	ctx context.Context,
	opts *yt.StartTxOptions,
) (tx yt.Tx, err error) {
	if err = t.pinger.CheckAlive(); err != nil {
		return
	}

	opts = internal.CopyStartTxOptions(opts)
	if opts.TransactionOptions == nil {
		opts.TransactionOptions = &yt.TransactionOptions{}
	}
	opts.TransactionID = t.ID()

	return BeginTx(ctx, t.Client, t.log, t.pinger.Stop(), t.config, opts)
}

func (t *TxInterceptor) Abort() (err error) {
	return t.pinger.TryAbort(func() error {
		return t.Client.AbortTx(t.pinger.Ctx(), t.pinger.ID(), nil)
	})
}

func (t *TxInterceptor) Commit() (err error) {
	return t.pinger.TryAbort(func() error {
		return t.Client.CommitTx(t.pinger.Ctx(), t.pinger.ID(), nil)
	})
}

func (t *TxInterceptor) Concatenate(
	ctx context.Context,
	sources []ypath.YPath,
	destination ypath.YPath,
	opts *yt.ConcatenateOptions,
) (err error) {
	return internal.Concatenate(ctx, &t.Encoder, t.BeginTx, sources, destination, opts)
}

func (t *TxInterceptor) ReadTable(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.ReadTableOptions,
) (yt.TableReader, error) {
	if smartreader.Enabled(opts) {
		return smartreader.NewReader(ctx, t, false, t.log, path, opts)
	}
	return t.Encoder.ReadTable(ctx, path, opts)
}

func (t *TxInterceptor) setTxID(call *Call) error {
	if err := t.pinger.CheckAlive(); err != nil {
		return err
	}

	req, ok := call.Req.(TransactionalRequest)
	if !ok {
		return xerrors.Errorf("call %q is not transactional", call.Method)
	}

	opts := &TransactionOptions{
		TransactionOptions: &yt.TransactionOptions{TransactionID: t.pinger.ID()},
	}

	req.SetTxOptions(opts)
	return nil
}

func (t *TxInterceptor) Intercept(
	ctx context.Context,
	call *Call,
	next CallInvoker,
	rsp proto.Message,
	opts ...bus.SendOption,
) (err error) {
	if err = t.setTxID(call); err != nil {
		return
	}

	return next(ctx, call, rsp, opts...)
}

func (t *TxInterceptor) ReadRow(
	ctx context.Context,
	call *Call,
	next ReadRowInvoker,
	rsp ProtoRowset,
) (r yt.TableReader, err error) {
	if err = t.setTxID(call); err != nil {
		return
	}

	return next(ctx, call, rsp)
}

func (t *TxInterceptor) MultiLookup(
	ctx context.Context,
	call *Call,
	next MultiLookupInvoker,
	rsp ProtoMultiLookupResp,
) (readers []yt.TableReader, err error) {
	if err = t.setTxID(call); err != nil {
		return
	}

	return next(ctx, call, rsp)
}
