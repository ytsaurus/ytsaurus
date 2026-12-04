package dq

import (
	"fmt"
	"strings"
	"unicode"

	"go.ytsaurus.tech/yt/go/yson"
)

// Restrict matching to plain absolute paths so YPath syntax cannot bypass a prefix.
func validateArtifactPath(value string) error {
	if value == "/" {
		return nil
	}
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

func (c *Config) validatePathPrefixes() error {
	for name, prefixes := range map[string][]string{
		"allowed_file_path_prefixes":  c.AllowedFilePathPrefixes,
		"allowed_layer_path_prefixes": c.AllowedLayerPathPrefixes,
	} {
		for _, prefix := range prefixes {
			if err := validateArtifactPath(prefix); err != nil {
				return fmt.Errorf("%s: invalid prefix %q: %w", name, prefix, err)
			}
		}
	}
	return nil
}

func validateAllowedPath(option, value string, prefixes []string) error {
	if len(prefixes) == 0 {
		return nil
	}
	if err := validateArtifactPath(value); err != nil {
		return fmt.Errorf("%s: invalid path %q: %w", option, value, err)
	}
	for _, prefix := range prefixes {
		if prefix == "/" || value == prefix || strings.HasPrefix(value, prefix+"/") {
			return nil
		}
	}
	return fmt.Errorf("%s: path %q is outside allowed prefixes %q", option, value, prefixes)
}

func (c *Controller) validateUserArtifactPaths(raw yson.RawValue, speclet Speclet) error {
	if speclet.BinaryCypressPath != nil {
		if err := validateAllowedPath("binary_cypress_path", *speclet.BinaryCypressPath, c.config.AllowedFilePathPrefixes); err != nil {
			return err
		}
	}
	if len(c.config.AllowedLayerPathPrefixes) == 0 {
		return nil
	}
	// Strawberry applies layer_paths after Prepare, overriding operation_layers.
	var common struct {
		LayerPaths []string `yson:"layer_paths"`
	}
	if err := yson.Unmarshal(raw, &common); err != nil {
		return err
	}
	for option, paths := range map[string][]string{
		"porto_layers":     speclet.PortoLayers,
		"operation_layers": speclet.OperationLayers,
		"layer_paths":      common.LayerPaths,
	} {
		for _, path := range paths {
			if err := validateAllowedPath(option, path, c.config.AllowedLayerPathPrefixes); err != nil {
				return err
			}
		}
	}
	return nil
}
