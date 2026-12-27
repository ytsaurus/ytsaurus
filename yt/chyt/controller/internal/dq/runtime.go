package dq

import (
	"context"
	"fmt"
	"strconv"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

func (c *Controller) coordinatorDir(alias string) ypath.Path {
	return c.root.Child(alias).Child("coordinator")
}

func (c *Controller) prepareCoordinatorDir(ctx context.Context, alias string) error {
	dir := c.coordinatorDir(alias)
	_, err := c.ytc.CreateNode(ctx, dir, yt.NodeMap, &yt.CreateNodeOptions{
		IgnoreExisting: true,
		Attributes: map[string]any{
			"opaque": true,
		},
	})
	if err != nil {
		return fmt.Errorf("failed to create DQ coordinator directory %q: %w", dir, err)
	}
	// IgnoreExisting does not update attributes of an existing node.
	if err := c.ytc.SetNode(ctx, dir.Attr("opaque"), true, nil); err != nil {
		return fmt.Errorf("failed to make DQ coordinator directory %q opaque: %w", dir, err)
	}
	return nil
}

type runtimePaths struct {
	StderrTable ypath.Path
	CoreTable   ypath.Path
}

func (c *Controller) prepareBlobTable(ctx context.Context, kind string, root ypath.Path, incarnationIndex int, expirationTimeout uint64) (ypath.Path, error) {
	path := root.Child(kind).Child(strconv.Itoa(incarnationIndex))
	_, err := c.ytc.CreateNode(ctx, path, yt.NodeTable, &yt.CreateNodeOptions{
		Force:     true,
		Recursive: true,
		Attributes: map[string]any{
			"expiration_timeout": expirationTimeout,
		},
	})
	return path, err
}

func (c *Controller) prepareRuntime(ctx context.Context, spec runtimeDataSpec, alias string, incarnationIndex int) (runtimePaths, error) {
	root := ypath.Path(spec.RuntimeDataPath).Child(alias)
	var paths runtimePaths

	stderrTable, err := c.prepareBlobTable(ctx, "stderrs", root, incarnationIndex, spec.RuntimeDataExpirationTimeout)
	if err != nil {
		return paths, err
	}
	paths.StderrTable = stderrTable

	coreTable, err := c.prepareBlobTable(ctx, "cores", root, incarnationIndex, spec.RuntimeDataExpirationTimeout)
	if err != nil {
		return paths, err
	}
	paths.CoreTable = coreTable

	return paths, nil
}
