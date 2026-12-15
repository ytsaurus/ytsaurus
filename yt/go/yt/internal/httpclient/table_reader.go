package httpclient

import (
	"context"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/internal"
	"go.ytsaurus.tech/yt/go/yt/internal/smartreader"
)

func decodeRspParams(ys []byte) (*internal.TableReaderRspParams, error) {
	var params internal.TableReaderRspParams
	if err := yson.Unmarshal(ys, &params); err != nil {
		return nil, err
	}
	return &params, nil
}

func (c *httpClient) ReadTable(
	ctx context.Context,
	path ypath.YPath,
	options *yt.ReadTableOptions,
) (r yt.TableReader, err error) {
	if smartreader.Enabled(options) {
		return smartreader.NewReaderInNewTx(ctx, c, c.log, path, options)
	} else {
		return c.Encoder.ReadTable(ctx, path, options)
	}
}
