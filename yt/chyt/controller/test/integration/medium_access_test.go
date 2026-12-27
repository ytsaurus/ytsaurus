package integration

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/chyt/controller/internal/api"
	"go.ytsaurus.tech/yt/chyt/controller/test/helpers"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

func prepareMediumAccessAPI(t *testing.T) (*helpers.Env, *helpers.RequestClient, string, string) {
	env, c := helpers.PrepareSleepAPI(t)
	c.User = helpers.GenerateAlias()
	_, err := env.YT.CreateObject(env.Ctx, yt.NodeUser, &yt.CreateObjectOptions{
		Attributes: map[string]any{"name": c.User},
	})
	require.NoError(t, err)

	allowed, denied := helpers.GenerateAlias(), helpers.GenerateAlias()
	for _, medium := range []string{allowed, denied} {
		action := yt.ActionAllow
		if medium == denied {
			action = yt.ActionDeny
		}
		_, err := env.YT.CreateObject(env.Ctx, yt.NodeDomesticMedium, &yt.CreateObjectOptions{
			Attributes: map[string]any{
				"name": medium,
				"acl": []yt.ACE{{
					Action: action, Subjects: []string{c.User}, Permissions: []yt.Permission{yt.PermissionUse},
				}},
			},
		})
		require.NoError(t, err)
	}
	return env, c, allowed, denied
}

func requireMediumAccessDenied(t *testing.T, r helpers.Response, medium, user string) {
	require.Equal(t, http.StatusBadRequest, r.StatusCode, string(r.Body))
	var response struct {
		Message string `yson:"message"`
	}
	require.NoError(t, yson.Unmarshal(r.Body, &response))
	require.Contains(t, response.Message, fmt.Sprintf("Use permission to medium %q denied for user %q", medium, user))
}

func TestHTTPAPIDiskMediumAccessOnCreation(t *testing.T) {
	t.Parallel()
	env, c, allowed, denied := prepareMediumAccessAPI(t)
	alias := helpers.GenerateAlias()
	r := c.MakePostRequest("create", api.RequestParams{Params: map[string]any{
		"alias": alias, "speclet_options": map[string]any{
			"disk_request": map[string]any{"medium_name": denied, "disk_space": int64(1024)},
		},
	}})
	requireMediumAccessDenied(t, r, denied, c.User)
	for _, path := range []ypath.Path{
		env.StrawberryRoot.Child(alias),
		env.StrawberryRoot.JoinChild(alias, "speclet"),
		ypath.Path("//sys/access_control_object_namespaces/sleep").Child(alias),
	} {
		exists, err := env.YT.NodeExists(env.Ctx, path, nil)
		require.NoError(t, err)
		require.False(t, exists, path)
	}

	r = c.MakePostRequest("create", api.RequestParams{Params: map[string]any{
		"alias": alias, "speclet_options": map[string]any{
			"disk_request": map[string]any{"medium_name": allowed, "disk_space": int64(1024)},
		},
	}})
	require.Equal(t, http.StatusOK, r.StatusCode, string(r.Body))
}

func TestHTTPAPIDiskMediumAccessOnModification(t *testing.T) {
	t.Parallel()
	env, c, allowed, denied := prepareMediumAccessAPI(t)
	alias := helpers.GenerateAlias()
	r := c.MakePostRequest("create", api.RequestParams{Params: map[string]any{
		"alias": alias, "speclet_options": map[string]any{
			"disk_request": map[string]any{"medium_name": allowed, "disk_space": int64(1024)},
			"test_option":  "old",
		},
	}})
	require.Equal(t, http.StatusOK, r.StatusCode, string(r.Body))
	specletPath := env.StrawberryRoot.JoinChild(alias, "speclet")
	readSpeclet := func() map[string]any {
		var snapshot map[string]any
		require.NoError(t, env.YT.GetNode(env.Ctx, specletPath.Attrs(), &snapshot, &yt.GetNodeOptions{
			Attributes: []string{"value", "revision"},
		}))
		return snapshot
	}
	initial := readSpeclet()

	for _, nested := range []bool{false, true} {
		for _, command := range []string{"set_option", "set_options", "edit_options", "set_speclet"} {
			if nested && command == "set_speclet" {
				continue
			}
			t.Run(fmt.Sprintf("%s/nested=%t", command, nested), func(t *testing.T) {
				key := "disk_request"
				var value any = map[string]any{"medium_name": denied, "disk_space": int64(2048)}
				if nested {
					key, value = "disk_request/medium_name", denied
				}
				options := map[string]any{key: value, "test_option": "new"}
				params := map[string]any{"alias": alias}
				switch command {
				case "set_option":
					params["key"], params["value"] = key, value
				case "set_options":
					params["options"] = options
				case "edit_options":
					params["options_to_set"] = map[string]any{key: value}
					params["options_to_remove"] = []string{"test_option"}
				case "set_speclet":
					params["speclet"] = options
				}
				r := c.MakePostRequest(command, api.RequestParams{Params: params})
				requireMediumAccessDenied(t, r, denied, c.User)
				require.Equal(t, initial, readSpeclet(), "rejected edits must preserve contents and revision")
			})
		}
	}
}
