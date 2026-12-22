package dq

import (
	"fmt"
	"os"
	"slices"
	"strings"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
)

const ytTokenVaultKey = "YT_TOKEN"

// resolvedCredentials is kept separately from the serializable controller config.
type resolvedCredentials struct {
	ID    string
	User  string
	Token string
}

type controllerSnapshot struct {
	CredentialsID      string `yson:"credentials_id,omitempty"`
	User               string `yson:"user,omitempty"`
	TokenHash          string `yson:"token_hash,omitempty"`
	DefaultSpecletHash string `yson:"default_speclet_hash,omitempty"`
}

func (c *Config) validateCredentials() error {
	ids := make(map[string]bool, len(c.Credentials))
	clusters := make(map[string]string)
	for _, credentials := range c.Credentials {
		if strings.TrimSpace(credentials.ID) == "" {
			return fmt.Errorf("credentials id must not be empty")
		}
		if ids[credentials.ID] {
			return fmt.Errorf("duplicate credentials id %q", credentials.ID)
		}
		ids[credentials.ID] = true
		if strings.TrimSpace(credentials.User) == "" {
			return fmt.Errorf("user must not be empty for credentials %q", credentials.ID)
		}
		if strings.TrimSpace(credentials.TokenEnv) == "" {
			return fmt.Errorf("token_env must not be empty for credentials %q", credentials.ID)
		}
		for _, cluster := range credentials.Clusters {
			if strings.TrimSpace(cluster) == "" {
				return fmt.Errorf("cluster name must not be empty for credentials %q", credentials.ID)
			}
			if previousID, ok := clusters[cluster]; ok {
				return fmt.Errorf("duplicate cluster %q in credentials %q (already listed in %q)", cluster, credentials.ID, previousID)
			}
			clusters[cluster] = credentials.ID
		}
	}
	return nil
}

func (c *Config) credentialsForCluster(cluster string) *CredentialsConfig {
	for i := range c.Credentials {
		if slices.Contains(c.Credentials[i].Clusters, cluster) {
			return &c.Credentials[i]
		}
	}
	return nil
}

func (c *Config) loadCredentials(cluster string) (*resolvedCredentials, error) {
	credentials := c.credentialsForCluster(cluster)
	if credentials == nil {
		return nil, nil
	}
	token := strings.TrimSpace(os.Getenv(credentials.TokenEnv))
	if token == "" {
		return nil, fmt.Errorf("environment variable %q for credentials %q is missing or empty", credentials.TokenEnv, credentials.ID)
	}
	return &resolvedCredentials{ID: credentials.ID, User: credentials.User, Token: token}, nil
}

func (c *Controller) resolveCredentials() (resolvedCredentials, error) {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	if c.credentials == nil {
		return resolvedCredentials{}, fmt.Errorf("no credentials configured for DQ cluster %q", c.cluster)
	}
	return *c.credentials, nil
}

func (c *Controller) updateSnapshot(credentials *resolvedCredentials) error {
	var snapshot controllerSnapshot
	if credentials != nil {
		snapshot.CredentialsID = credentials.ID
		snapshot.User = credentials.User
		encoder := strawberry.NewYsonHashEncoder()
		if err := encoder.Encode(credentials.Token); err != nil {
			return fmt.Errorf("failed to hash DQ token: %w", err)
		}
		snapshot.TokenHash = encoder.Sum()
	}
	if c.config.DefaultSpeclet != nil {
		encoder := strawberry.NewYsonHashEncoder()
		if err := encoder.Encode(c.config.DefaultSpeclet); err != nil {
			return fmt.Errorf("failed to hash DQ defaults: %w", err)
		}
		snapshot.DefaultSpecletHash = encoder.Sum()
	}
	c.credentials = credentials
	c.snapshot = snapshot
	return nil
}
