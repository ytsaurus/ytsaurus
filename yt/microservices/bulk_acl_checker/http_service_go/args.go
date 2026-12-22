package main

import (
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"go.ytsaurus.tech/yt/microservices/lib/go/ytmsvc"
)

func ParseArgsAndRunServer() {
	var rootCmd = &cobra.Command{
		Use:   "http_server",
		Short: "Check user access to some path on YT cluster.",
		Run:   RunServer,
		PreRunE: func(cmd *cobra.Command, _ []string) error {
			if ytmsvc.Must(cmd.Flags().GetDuration("cache-update-period")) <= 0 {
				return fmt.Errorf("cache-update-period must be positive")
			}
			// The LRU cache never expires entries when the TTL is not positive.
			for _, flag := range []string{"acl-cache-ttl", "banned-cache-ttl", "aco-cache-ttl"} {
				if ytmsvc.Must(cmd.Flags().GetDuration(flag)) <= 0 {
					return fmt.Errorf("%s must be positive", flag)
				}
			}
			return nil
		},
	}

	extendRootCmd(rootCmd)

	rootCmd.Flags().Uint16P("port", "p", 80, "HTTP Server port")
	rootCmd.Flags().Uint16P("concurrency", "c", 1, "Load updates concurrency level")
	rootCmd.Flags().StringSliceP("include", "i", nil, "Include clusters to serve")
	rootCmd.Flags().StringSliceP("exclude", "e", nil, "Exclude clusters from serve")
	rootCmd.Flags().String("snapshot-root", "//sys/admin/yt-microservices/bulk_acl_checker", "Path to ACL dumps")
	rootCmd.Flags().String("user-root", "//sys/admin/snapshots/user_exports", "Path to user exports")
	rootCmd.Flags().String("token-env-variable", "YT_BULK_ACL_CHECKER_TOKEN", "Environment variable that specifies the token used when accessing YT")
	rootCmd.Flags().String("debug-login", "", "Use a static login and listen on loopback only; intended for local integration tests")
	rootCmd.Flags().Duration("cache-update-period", 30*time.Second, "Period between ACL cache updates")
	rootCmd.Flags().Duration("acl-cache-ttl", defaultACLCacheTTL, "Time to live of the cached results of ACL checks performed by the master")
	rootCmd.Flags().Duration("banned-cache-ttl", defaultBannedCacheTTL, "Time to live of the cached banned attribute of a user")
	rootCmd.Flags().Duration("aco-cache-ttl", defaultACOCacheTTL, "Time to live of the cached use permission of a caller on the user_acl_tree_any access control object")

	ytmsvc.Must0(rootCmd.Execute())
}
