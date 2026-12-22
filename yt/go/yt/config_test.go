package yt

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestClusterURL(t *testing.T) {
	type config struct {
		proxy                   string
		defaultSuffix           string
		useTLS                  bool
		useTVM                  bool
		ytProxyUrlAliasingValue string
	}

	tvmHTTPPort := fmt.Sprint(TVMOnlyHTTPProxyPort)
	tvmHTTPSPort := fmt.Sprint(TVMOnlyHTTPSProxyPort)

	for _, test := range []struct {
		name        string
		config      config
		expectedURL string
	}{
		{
			"localhost",
			config{proxy: "localhost"},
			"http://localhost",
		},
		{
			"localhost w port",
			config{proxy: "localhost:23924"},
			"http://localhost:23924",
		},
		{
			"short name w port",
			config{proxy: "hostname:123"},
			"http://hostname:123",
		},
		{
			"short_host_w_scheme",
			config{proxy: "https://cluster1"},
			"https://cluster1",
		},
		{
			"cluster name",
			config{proxy: "cluster1"},
			"http://cluster1.yt.yandex.net",
		},
		{
			"proxy_fqdn",
			config{proxy: "sas4-5340-proxy-cluster1.man-pre.yp-c.yandex.net:80"},
			"http://sas4-5340-proxy-cluster1.man-pre.yp-c.yandex.net:80",
		},
		{
			"tvm_only",
			config{proxy: "cluster1", useTVM: true},
			"http://tvm.cluster1.yt.yandex.net:" + tvmHTTPPort,
		},
		{
			"tvm_only_https",
			config{proxy: "https://cluster1", useTVM: true},
			"https://tvm.cluster1:" + tvmHTTPSPort,
		},
		{
			"tvm_only_http",
			config{proxy: "http://cluster1", useTVM: true},
			"http://tvm.cluster1:" + tvmHTTPPort,
		},
		{
			"default_suffix",
			config{proxy: "cluster1", defaultSuffix: ".imaginary.yt.yandex.net"},
			"http://cluster1.imaginary.yt.yandex.net",
		},
		{
			"cluster_name config https",
			config{proxy: "cluster1", useTLS: true},
			"https://cluster1.yt.yandex.net",
		},
		{
			"localhost",
			config{proxy: "localhost", useTLS: true},
			"https://localhost",
		},
		{
			"localhost override",
			config{proxy: "http://localhost", useTLS: true},
			"http://localhost",
		},
		{
			"cluster_name url priority over config 1",
			config{proxy: "http://cluster1.yt.domain.net", useTLS: true},
			"http://cluster1.yt.domain.net",
		},
		{
			"cluster_name url priority over config 2",
			config{proxy: "https://cluster1.yt.domain.net", useTLS: false},
			"https://cluster1.yt.domain.net",
		},
		{
			"proxy_fqdn config https",
			config{proxy: "sas4-5340-proxy-cluster1.man-pre.yp-c.domain.net:80", useTLS: true},
			"https://sas4-5340-proxy-cluster1.man-pre.yp-c.domain.net:80",
		},
		{
			"tvm_only config https",
			config{proxy: "cluster1", useTVM: true, useTLS: true},
			"https://tvm.cluster1.yt.yandex.net:" + tvmHTTPSPort,
		},
		{
			"default_suffix config https",
			config{proxy: "cluster1", defaultSuffix: ".imaginary.yt.cluster.net", useTLS: true},
			"https://cluster1.imaginary.yt.cluster.net",
		},
		{
			"ipv4",
			config{proxy: "127.0.0.1"},
			"http://127.0.0.1",
		},
		{
			"ipv4 with port",
			config{proxy: "127.0.0.1:23924"},
			"http://127.0.0.1:23924",
		},
		{
			"ipv4 with scheme and port",
			config{proxy: "https://127.0.0.1:23924"},
			"https://127.0.0.1:23924",
		},
		{
			"ipv6",
			config{proxy: "[::1]"},
			"http://[::1]",
		},
		{
			"ipv4-mapped",
			config{proxy: "[::ffff:127.0.0.1]"},
			"http://[::ffff:127.0.0.1]",
		},
		{
			"ipv6 with port",
			config{proxy: "[::1]:23924"},
			"http://[::1]:23924",
		},
		{
			"ipv6 with scheme and port",
			config{proxy: "https://[::1]:23924"},
			"https://[::1]:23924",
		},
		{
			"alias found",
			config{
				proxy:                   "cluster3",
				ytProxyUrlAliasingValue: `{"cluster2"="http://127.0.0.1:30799";"cluster3"="http://127.0.0.1:30399";}`,
			},
			"http://127.0.0.1:30399",
		},
		{
			"alias not found",
			config{
				proxy:                   "cluster4",
				ytProxyUrlAliasingValue: `{"cluster2"="http://127.0.0.1:30799";"cluster3"="http://127.0.0.1:30399";}`,
			},
			"http://cluster4.yt.yandex.net",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.config.defaultSuffix != "" {
				t.Skip("default_suffix is not supported yet")
			}
			if test.config.ytProxyUrlAliasingValue != "" {
				require.NoError(t, os.Setenv("YT_PROXY_URL_ALIASING_CONFIG", test.config.ytProxyUrlAliasingValue))
				defer func() {
					require.NoError(t, os.Unsetenv("YT_PROXY_URL_ALIASING_CONFIG"))
				}()
			}

			conf := Config{
				Proxy:              test.config.proxy,
				UseTLS:             test.config.useTLS,
				UseTVMOnlyEndpoint: test.config.useTVM,
			}

			clusterURL, err := conf.GetClusterURL()
			require.NoError(t, err)

			url := clusterURL.Scheme + "://" + clusterURL.Address
			require.Equal(t, test.expectedURL, url)
		})
	}
}

func TestGetIPVersion(t *testing.T) {
	for _, tc := range []struct {
		name      string
		ipVersion IPVersion
		envIPv4   string
		envIPv6   string
		want      IPVersion
		wantNet   string
	}{
		{
			name:      "config ipv4 ignores env ipv6",
			ipVersion: IPVersionV4,
			envIPv4:   "",
			envIPv6:   "true",
			want:      IPVersionV4,
			wantNet:   "tcp4",
		},
		{
			name:      "config ipv6 ignores env ipv4",
			ipVersion: IPVersionV6,
			envIPv4:   "true",
			envIPv6:   "",
			want:      IPVersionV6,
			wantNet:   "tcp6",
		},
		{
			name:      "config ipv4 ignores both env",
			ipVersion: IPVersionV4,
			envIPv4:   "true",
			envIPv6:   "true",
			want:      IPVersionV4,
			wantNet:   "tcp4",
		},
		{
			name:      "env force ipv4",
			ipVersion: IPVersionAny,
			envIPv4:   "true",
			envIPv6:   "",
			want:      IPVersionV4,
			wantNet:   "tcp4",
		},
		{
			name:      "env force ipv6",
			ipVersion: IPVersionAny,
			envIPv4:   "",
			envIPv6:   "true",
			want:      IPVersionV6,
			wantNet:   "tcp6",
		},
		{
			name:      "both env true prefers ipv4",
			ipVersion: IPVersionAny,
			envIPv4:   "true",
			envIPv6:   "true",
			want:      IPVersionV4,
			wantNet:   "tcp4",
		},
		{
			name:      "any no env",
			ipVersion: IPVersionAny,
			envIPv4:   "",
			envIPv6:   "",
			want:      IPVersionAny,
			wantNet:   "tcp",
		},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("YT_FORCE_IPV4", tc.envIPv4)
			t.Setenv("YT_FORCE_IPV6", tc.envIPv6)

			conf := Config{IPVersion: tc.ipVersion}
			got := conf.GetIPVersion()
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.wantNet, got.Network())
		})
	}
}

func TestGetClusterName(t *testing.T) {
	t.Setenv("YT_PROXY_URL_ALIASING_CONFIG", `{remote="proxy.example.org"}`)
	for _, tc := range []struct {
		name, proxy, env, want string
	}{
		{"environment", "", "remote", "remote"},
		{"explicit overrides environment", "remote", "local", "remote"},
		{"default suffix", "https://remote.yt.yandex.net:443", "", "remote"},
		{"custom FQDN", "http-proxies.yt.svc.cluster.local", "", "http-proxies.yt.svc.cluster.local"},
		{"host and port", "localhost:8080", "", "localhost"},
		{"IPv4", "127.0.0.1:8080", "", "127.0.0.1"},
		{"IPv6", "http://[::1]:8080", "", "::1"},
		{"missing proxy", "", "", ""},
		{"empty host", "https://:443", "", ""},
		{"invalid URL", "http://[", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("YT_PROXY", tc.env)
			got, err := (&Config{Proxy: tc.proxy, UseTVMOnlyEndpoint: true}).GetClusterName()
			if tc.want == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
