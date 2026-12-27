package ytsys

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type scopeConfigClient struct {
	yt.Client
	section string
	config  string
}

func (c scopeConfigClient) GetNode(ctx context.Context, path ypath.YPath, result any, options *yt.GetNodeOptions) error {
	switch path {
	case ypath.Path("//sys/cluster_nodes/node:9012/orchid/config/hotswap_manager"):
		if c.section == "" {
			return &yterrors.Error{Code: yterrors.CodeResolveError}
		}
		return yson.Unmarshal([]byte(c.section), result)
	case ypath.Path("//sys/cluster_nodes/node:9012/orchid/config"):
		if c.config == "" {
			return &yterrors.Error{Code: yterrors.CodeResolveError}
		}
		return yson.Unmarshal([]byte(c.config), result)
	}
	return fmt.Errorf("unexpected config path %v", path)
}

func TestHasDiskScope(t *testing.T) {
	node := &Node{Addr: &Addr{FQDN: "node", Port: "9012"}}
	for _, test := range []struct {
		name    string
		section string
		config  string
		scoped  bool
		wantErr bool
	}{
		{name: "scope_absent", section: "{}"},
		{name: "scope_present", section: "{disk_scope={fs_labels=[disk]}}", scoped: true},
		{name: "section_absent", config: "{}"},
		{name: "invalid_scope", section: "{disk_scope=42}", config: "{}", wantErr: true},
		{name: "scope_in_parent", config: "{hotswap_manager={disk_scope={}}}", scoped: true},
		{name: "config_unavailable", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := &Client{yc: scopeConfigClient{section: test.section, config: test.config}}
			got, err := client.HasDiskScope(context.Background(), node)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, test.scoped, got)
		})
	}
}

type maintenanceRequestsClient struct {
	yt.Client
}

func (c maintenanceRequestsClient) GetNode(ctx context.Context, path ypath.YPath, result any, options *yt.GetNodeOptions) error {
	if path != ypath.Path("//sys/cluster_nodes/node:9012/@maintenance_requests") {
		return fmt.Errorf("unexpected maintenance path %v", path)
	}
	return yson.Unmarshal([]byte(`{"1-2-3-4"={user=ops;comment=restart;timestamp="2026-01-02T03:04:05.000000Z";type=pending_restart}}`), result)
}

func TestGetSystemMaintenanceRequests(t *testing.T) {
	client := &Client{yc: maintenanceRequestsClient{}}
	node := &Node{Addr: &Addr{FQDN: "node", Port: "9012"}}
	requests, err := client.GetSystemMaintenanceRequests(context.Background(), node)
	require.NoError(t, err)
	timestamp, err := yson.UnmarshalTime("2026-01-02T03:04:05.000000Z")
	require.NoError(t, err)
	require.Equal(t, SystemMaintenanceRequestMap{
		"1-2-3-4": {User: "ops", Comment: "restart", Timestamp: timestamp, Type: yt.MaintenanceTypePendingRestart},
	}, requests)
}
