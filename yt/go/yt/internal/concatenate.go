package internal

import (
	"context"
	"slices"

	"golang.org/x/xerrors"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

const concatenateBatchSize = 20

func Concatenate(
	ctx context.Context,
	encoder yt.CypressClient,
	beginTx func(ctx context.Context, options *yt.StartTxOptions) (yt.Tx, error),
	sources []ypath.YPath,
	destination ypath.YPath,
	options *yt.ConcatenateOptions,
) error {
	if len(sources) == 0 {
		return xerrors.New("concatenate: sources must be non-empty")
	}
	if options == nil {
		options = &yt.ConcatenateOptions{}
	}

	exists, err := encoder.NodeExists(ctx, destination.YPath(), &yt.NodeExistsOptions{TransactionOptions: options.TransactionOptions})
	if err != nil {
		return err
	}
	if exists && len(sources) <= concatenateBatchSize {
		return encoder.Concatenate(ctx, sources, destination, options)
	}

	tx, err := beginTx(ctx, &yt.StartTxOptions{TransactionOptions: options.TransactionOptions})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Abort() }()

	if !exists {
		var typ yt.NodeType
		if err := tx.GetNode(ctx, sources[0].YPath().Attr("type"), &typ, nil); err != nil {
			return err
		}
		if _, err := tx.CreateNode(ctx, destination.YPath(), typ, &yt.CreateNodeOptions{IgnoreExisting: true}); err != nil {
			return err
		}
	}

	for batch := range slices.Chunk(sources, concatenateBatchSize) {
		if err := tx.Concatenate(ctx, batch, destination, nil); err != nil {
			return err
		}
		destination = ypath.NewRich(destination.YPath().String()).SetAppend()
	}

	return tx.Commit()
}
