package rpcclient

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"

	"github.com/golang/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/proto/client/api/rpc_proxy"
	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/internal"
	"go.ytsaurus.tech/yt/go/yt/internal/smartreader"
)

func (c *client) ReadTable(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.ReadTableOptions,
) (yt.TableReader, error) {
	if smartreader.Enabled(opts) {
		return smartreader.NewReaderInNewTx(ctx, c, c.log, path, opts)
	}
	return c.Encoder.ReadTable(ctx, path, opts)
}

func (e *Encoder) ReadTable(
	ctx context.Context,
	path ypath.YPath,
	opts *yt.ReadTableOptions,
) (r yt.TableReader, err error) {
	if opts == nil {
		opts = &yt.ReadTableOptions{}
	}

	req := &rpc_proxy.TReqReadTable{
		Unordered:                         &opts.Unordered,
		DesiredRowsetFormat:               rpc_proxy.ERowsetFormat_RF_FORMAT.Enum(),
		Format:                            []byte("<format=binary>yson"),
		TransactionalOptions:              convertTransactionOptions(opts.TransactionOptions),
		SuppressableAccessTrackingOptions: convertAccessTrackingOptions(opts.AccessTrackingOptions),
	}
	var tableSchema *schema.Schema
	if opts.Format != nil {
		if path, tableSchema, err = internal.PrepareSkiffRead(ctx, e, path, opts.Format); err != nil {
			return nil, err
		}
		if req.Format, err = yson.Marshal(opts.Format); err != nil {
			return nil, xerrors.Errorf("unable to serialize format: %w", err)
		}
	}
	if err = convertControlAttributes(opts.ControlAttributes, req); err != nil {
		return nil, err
	}
	if req.Path, err = convertRichPath(path); err != nil {
		return nil, xerrors.Errorf("unable to serialize path: %w", err)
	}
	if opts.TableReader != nil {
		if req.Config, err = yson.Marshal(opts.TableReader); err != nil {
			return nil, xerrors.Errorf("unable to serialize table reader config: %w", err)
		}
	}

	call := e.newCall(MethodReadTable, NewReadTableRequest(req), nil)
	stream := bus.NewResponseStream(ctx, func(ctx context.Context, opt bus.SendOption) error {
		return e.InvokeStream(ctx, call, &rpc_proxy.TRspReadTable{}, opt)
	})

	rawMeta, err := stream.Next()
	if err != nil {
		stream.Close()
		return nil, err
	}
	meta := &rpc_proxy.TRspReadTableMeta{}
	if err = proto.Unmarshal(rawMeta, meta); err != nil {
		stream.Close()
		return nil, xerrors.Errorf("unable to deserialize table reader meta: %w", err)
	}

	var rows io.ReadCloser = &rowStreamReader{stream: stream}
	if opts.StartRowIndexOnly != nil && *opts.StartRowIndexOnly {
		stream.Close()
		rows = io.NopCloser(bytes.NewReader(nil))
	}

	totalRowCount := meta.GetStatistics().GetTotalRowCount()
	rspParams := &internal.TableReaderRspParams{ApproximateRowCount: &totalRowCount}
	// StartRowIndex is known only for a non-empty read.
	if totalRowCount > 0 {
		rspParams.StartRowIndex = ptr.Int64(meta.GetStartRowIndex())
	}
	return internal.NewTableReader(rows, opts.Format, tableSchema, rspParams)
}

func (e *Encoder) ReadTablePartition(
	ctx context.Context,
	cookie []byte,
	opts *yt.ReadTablePartitionOptions,
) (r yt.TablePartitionReader, err error) {
	if opts == nil {
		opts = &yt.ReadTablePartitionOptions{}
	}
	if err = internal.ValidatePartitionFormat(opts); err != nil {
		return nil, err
	}

	var attrs rpc_proxy.TReqReadTable
	if err = convertControlAttributes(opts.ControlAttributes, &attrs); err != nil {
		return nil, err
	}

	req := &rpc_proxy.TReqReadTablePartition{
		Cookie:              cookie,
		EnableTableIndex:    attrs.EnableTableIndex,
		EnableRowIndex:      attrs.EnableRowIndex,
		EnableRangeIndex:    attrs.EnableRangeIndex,
		DesiredRowsetFormat: rpc_proxy.ERowsetFormat_RF_FORMAT.Enum(),
		Format:              []byte("<format=binary>yson"),
	}
	if opts.Format != nil {
		if req.Format, err = yson.Marshal(opts.Format); err != nil {
			return nil, xerrors.Errorf("unable to serialize format: %w", err)
		}
	}
	if opts.TableReader != nil {
		if req.Config, err = yson.Marshal(opts.TableReader); err != nil {
			return nil, xerrors.Errorf("unable to serialize table reader config: %w", err)
		}
	}

	call := e.newCall(MethodReadTablePartition, NewReadTablePartitionRequest(req), nil)
	stream := bus.NewResponseStream(ctx, func(ctx context.Context, opt bus.SendOption) error {
		return e.InvokeStream(ctx, call, &rpc_proxy.TRspReadTablePartition{}, opt)
	})

	// The first attachment is TRspReadTablePartitionMeta, it has no fields.
	if _, err = stream.Next(); err != nil {
		stream.Close()
		return nil, err
	}
	return internal.NewTableReader(&rowStreamReader{stream: stream, withoutStatistics: true}, opts.Format, opts.TableSchema, nil)
}

func convertControlAttributes(attrs any, req *rpc_proxy.TReqReadTable) error {
	if attrs == nil {
		return nil
	}

	raw, err := yson.Marshal(attrs)
	if err != nil {
		return xerrors.Errorf("unable to serialize control attributes: %w", err)
	}
	var flags map[string]bool
	if err = yson.Unmarshal(raw, &flags); err != nil {
		return xerrors.Errorf("unable to deserialize control attributes: %w", err)
	}

	for name, enabled := range flags {
		switch name {
		case "enable_table_index":
			req.EnableTableIndex = ptr.Bool(enabled)
		case "enable_row_index":
			req.EnableRowIndex = ptr.Bool(enabled)
		case "enable_range_index":
			req.EnableRangeIndex = ptr.Bool(enabled)
		case "enable_any_unpacking":
			req.EnableAnyUnpacking = ptr.Bool(enabled)
		default:
			if enabled {
				return xerrors.Errorf("rpc client does not support control attribute %q", name)
			}
		}
	}
	return nil
}

// rowStreamReader joins the rows of the stream blocks into a single YSON list fragment.
type rowStreamReader struct {
	stream            *bus.ResponseStream
	withoutStatistics bool
	rows              []byte
}

func (r *rowStreamReader) Read(p []byte) (int, error) {
	for len(r.rows) == 0 {
		block, err := r.stream.Next()
		if err != nil {
			return 0, err
		}
		if r.rows, err = unpackRows(block, r.withoutStatistics); err != nil {
			return 0, err
		}
	}

	n := copy(p, r.rows)
	r.rows = r.rows[n:]
	return n, nil
}

func (r *rowStreamReader) Close() error {
	r.stream.Close()
	return nil
}

// unpackRows is the inverse of SerializeRowStreamBlockEnvelope in yt/yt/client/api/rpc_proxy/row_stream.cpp:
// the block is the rowset and its statistics or just the rowset, the rowset is the descriptor and the rows.
func unpackRows(block []byte, withoutStatistics bool) ([]byte, error) {
	parts, err := unpackPair(block)
	if err != nil || withoutStatistics {
		return parts[1], err
	}
	parts, err = unpackPair(parts[0])
	return parts[1], err
}

// unpackPair splits data that holds int32 part count and then int64 size and bytes of each part.
func unpackPair(data []byte) (parts [2][]byte, err error) {
	if len(data) < 4 || binary.LittleEndian.Uint32(data) != uint32(len(parts)) {
		return parts, xerrors.Errorf("row stream block must consist of %d parts", len(parts))
	}
	data = data[4:]

	for i := range parts {
		if len(data) < 8 || binary.LittleEndian.Uint64(data) > uint64(len(data)-8) {
			return parts, xerrors.New("row stream block is truncated")
		}
		size := 8 + binary.LittleEndian.Uint64(data)
		parts[i], data = data[8:size], data[size:]
	}
	return parts, nil
}
