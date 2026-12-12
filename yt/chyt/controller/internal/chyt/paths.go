package chyt

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

func (c *Config) allowedArtifactPathPrefixes() []ypath.Path {
	if c.AllowedArtifactPathPrefixes != nil {
		return *c.AllowedArtifactPathPrefixes
	}
	return []ypath.Path{CHYTBinaryDirectory, TrampolineBinaryDirectory, "//sys/clickhouse/geodata"}
}

// Accept only plain absolute paths: YPath selectors, escapes, object IDs and
// relative components must not change the meaning of the prefix check.
func validateArtifactPath(path ypath.Path) error {
	value := path.String()
	if !strings.HasPrefix(value, "//") || strings.ContainsAny(value, `\@&*[]{}<>`) || strings.ContainsFunc(value, unicode.IsControl) {
		return fmt.Errorf("expected a plain absolute Cypress path without YPath attributes, selectors or escapes")
	}
	for _, component := range strings.Split(value[2:], "/") {
		if component == "" || component == "." || component == ".." {
			return fmt.Errorf("Cypress path components must not be empty, '.' or '..'")
		}
	}
	return nil
}

func (c *Controller) validateAllowedArtifactPath(path ypath.Path) error {
	if err := validateArtifactPath(path); err != nil {
		return fmt.Errorf("invalid artifact path %q: %w", path, err)
	}
	for _, prefix := range c.config.allowedArtifactPathPrefixes() {
		if path == prefix || strings.HasPrefix(path.String(), prefix.String()+"/") {
			return nil
		}
	}
	return fmt.Errorf("artifact path %q is outside allowed_artifact_path_prefixes", path)
}

func (c *Controller) resolveArtifactPath(ctx context.Context, path ypath.Path) (ypath.Path, error) {
	if err := c.validateAllowedArtifactPath(path); err != nil {
		return "", err
	}
	var node struct {
		ID   yt.NodeID   `yson:"id,attr"`
		Path ypath.Path  `yson:"path,attr"`
		Type yt.NodeType `yson:"type,attr"`
	}
	// Resolve all symlinks, including links in intermediate path components,
	// and obtain the ID and canonical path of the same object in one request.
	if err := c.ytc.GetNode(ctx, path, &node, &yt.GetNodeOptions{
		Attributes: []string{"id", "path", "type"},
	}); err != nil {
		return "", fmt.Errorf("failed to resolve artifact %q: %w", path, err)
	}
	if node.Type != yt.NodeFile {
		return "", fmt.Errorf("artifact %q must be a Cypress file, got %q", path, node.Type)
	}
	if err := c.validateAllowedArtifactPath(node.Path); err != nil {
		return "", fmt.Errorf("artifact %q resolves to a forbidden path: %w", path, err)
	}
	// Never let a subsequently replaced symlink select a different object.
	return node.ID.YPath(), nil
}

func (c *Controller) resolveLayerPaths(ctx context.Context, paths []ypath.Path) ([]ypath.Path, error) {
	if paths == nil {
		return nil, nil
	}
	resolved := make([]ypath.Path, 0, len(paths))
	for _, path := range paths {
		id, err := c.resolveArtifactPath(ctx, path)
		if err != nil {
			return nil, fmt.Errorf("invalid layer_paths: %w", err)
		}
		resolved = append(resolved, id)
	}
	return resolved, nil
}
