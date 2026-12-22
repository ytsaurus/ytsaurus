package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
	bac_lib "go.ytsaurus.tech/yt/microservices/bulk_acl_checker/lib_go"
)

func testAccess(object, immediateDescendants, otherDescendants bool) *bac_lib.NodeAccess {
	return &bac_lib.NodeAccess{Object: object, ImmediateDescendants: immediateDescendants, OtherDescendants: otherDescendants}
}

func testACLTree(access *bac_lib.NodeAccess, children map[string]*bac_lib.ACLTree) *bac_lib.ACLTree {
	return &bac_lib.ACLTree{Access: access, Children: children}
}

// nestedAllowTree is the example of a nested allow from the design: //home allows read to the whole subtree,
// //home/projects/internal and //home/projects/private deny it, and //home/projects/internal/published allows it again.
func nestedAllowTree() *bac_lib.ACLTree {
	return testACLTree(nil, map[string]*bac_lib.ACLTree{
		"home": testACLTree(testAccess(true, true, true), map[string]*bac_lib.ACLTree{
			"projects": testACLTree(nil, map[string]*bac_lib.ACLTree{
				"internal": testACLTree(testAccess(false, false, false), map[string]*bac_lib.ACLTree{
					"published": testACLTree(testAccess(true, true, true), nil),
				}),
				"private": testACLTree(testAccess(false, false, false), nil),
				"public":  testACLTree(nil, nil),
			}),
		}),
	})
}

func TestCollectAccessTransitions(t *testing.T) {
	for _, testCase := range []struct {
		name                    string
		tree                    *bac_lib.ACLTree
		path                    string
		limit                   int64
		expectedTransitions     AccessTransitions
		expectedSubtreeReadable bool
		expectedTruncated       bool
	}{
		{
			name:                    "nested allow within the limit",
			tree:                    nestedAllowTree(),
			path:                    "//home/projects",
			limit:                   3,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//home/projects/internal", "//home/projects/private"}, Reallowed: []string{"//home/projects/internal/published"}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "nested allow over the limit stops depth-first",
			tree:                    nestedAllowTree(),
			path:                    "//home/projects",
			limit:                   2,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//home/projects/internal"}, Reallowed: []string{"//home/projects/internal/published"}},
			expectedSubtreeReadable: false,
			expectedTruncated:       true,
		},
		{
			name:                    "object only access of the path",
			tree:                    testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), map[string]*bac_lib.ACLTree{"table": testACLTree(testAccess(true, false, false), nil)})}),
			path:                    "//a/table",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/table/*"}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "denied immediate descendants",
			tree:                    testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, false, true), nil)}),
			path:                    "//a",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/*"}, Reallowed: []string{"//a/*/*"}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name: "node without read under a parent without read is hidden",
			tree: testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), map[string]*bac_lib.ACLTree{
				"b": testACLTree(testAccess(false, true, true), map[string]*bac_lib.ACLTree{"secret": testACLTree(testAccess(false, false, false), nil)}),
			})}),
			path:                    "//a",
			limit:                   2,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/b"}, Reallowed: []string{"//a/b/*"}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name: "pattern without read on its node and parent is hidden",
			tree: testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), map[string]*bac_lib.ACLTree{
				"b": testACLTree(testAccess(false, false, false), map[string]*bac_lib.ACLTree{"c": testACLTree(testAccess(false, true, true), nil)}),
			})}),
			path:                    "//a",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/b"}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "patterns of the root",
			tree:                    testACLTree(testAccess(true, false, false), nil),
			path:                    "/",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"/*"}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "child of the root",
			tree:                    testACLTree(testAccess(true, true, true), map[string]*bac_lib.ACLTree{"home": testACLTree(testAccess(false, false, false), nil)}),
			path:                    "/",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//home"}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name: "own access of a child that reallows the descendants denied by its parent",
			tree: testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, false), map[string]*bac_lib.ACLTree{
				"c": testACLTree(testAccess(true, true, true), nil),
			})}),
			path:                    "//a",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/*/*"}, Reallowed: []string{"//a/c/*"}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name: "own access of a child equal to the inherited one",
			tree: testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, false), map[string]*bac_lib.ACLTree{
				"c": testACLTree(testAccess(true, false, false), nil),
			})}),
			path:                    "//a",
			limit:                   1,
			expectedTransitions:     AccessTransitions{Disallowed: []string{"//a/*/*"}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "patterns of a name that ends with an escaped slash",
			tree:                    testACLTree(nil, map[string]*bac_lib.ACLTree{`a\/`: testACLTree(testAccess(true, false, false), nil)}),
			path:                    `//a\/`,
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{`//a\//*`}, Reallowed: []string{}},
			expectedSubtreeReadable: false,
			expectedTruncated:       false,
		},
		{
			name:                    "path missing from the tree under a readable subtree",
			tree:                    testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), nil)}),
			path:                    "//a/b",
			limit:                   100,
			expectedTransitions:     AccessTransitions{Disallowed: []string{}, Reallowed: []string{}},
			expectedSubtreeReadable: true,
			expectedTruncated:       false,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			transitions, subtreeReadable, truncated := collectAccessTransitions(testCase.tree, testCase.path, testCase.limit)
			require.Equal(t, testCase.expectedTransitions, transitions)
			require.Equal(t, testCase.expectedSubtreeReadable, subtreeReadable)
			require.Equal(t, testCase.expectedTruncated, truncated)
		})
	}
}

func TestAuthorizeExportByACLTree(t *testing.T) {
	readableTree := testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), nil)})
	denyingTree := nestedAllowTree()
	for _, testCase := range []struct {
		name      string
		path      string
		bacStatus int
		// bacResponse is the body of the response of Bulk ACL Checker.
		bacResponse        any
		expectedAccess     *exportAccess
		expectedMessage    string
		expectedAttributes map[string]any
		expectedCode       yterrors.ErrorCode
		// expectedInnerError is the message and the attributes of the only inner error.
		expectedInnerError *yterrors.Error
	}{
		{
			name:           "readable path",
			path:           "//a",
			bacStatus:      http.StatusOK,
			bacResponse:    bac_lib.UserACLTreeResponse{Path: "//a", ACLSnapshotID: "1-2", ACLTree: readableTree},
			expectedAccess: &exportAccess{ACLSnapshotID: "1-2", ACLTree: readableTree},
		},
		{
			name:           "readable path with denied nodes in its subtree",
			path:           "//home/projects",
			bacStatus:      http.StatusOK,
			bacResponse:    bac_lib.UserACLTreeResponse{Path: "//home/projects", ACLSnapshotID: "1-2", ACLTree: denyingTree},
			expectedAccess: &exportAccess{ACLSnapshotID: "1-2", ACLTree: denyingTree},
		},
		{
			name:            "path without read",
			path:            "//home/projects/internal",
			bacStatus:       http.StatusOK,
			bacResponse:     bac_lib.UserACLTreeResponse{Path: "//home/projects/internal", ACLSnapshotID: "1-2", ACLTree: denyingTree},
			expectedMessage: "Access log export requires read access to path",
			expectedAttributes: map[string]any{
				"user":            "alice",
				"permissions":     []yt.Permission{yt.PermissionRead},
				"path":            "//home/projects/internal",
				"cluster":         "ytserver",
				"acl_snapshot_id": "1-2",
			},
		},
		{
			name:            "banned user",
			path:            "//a",
			bacStatus:       http.StatusBadRequest,
			bacResponse:     yterrors.Err(yterrors.CodeUserBanned, "the user is banned or no longer exists on the cluster"),
			expectedMessage: "Could not get the ACL tree of the user from Bulk ACL Checker",
			expectedCode:    yterrors.CodeUserBanned,
		},
		{
			name:            "response without a tree",
			path:            "//a",
			bacStatus:       http.StatusOK,
			bacResponse:     bac_lib.UserACLTreeResponse{Path: "//a", ACLSnapshotID: "1-2", ACLTree: nil},
			expectedMessage: "Could not get the ACL tree of the user from Bulk ACL Checker",
			expectedInnerError: &yterrors.Error{
				Message:    "Bulk ACL Checker returned no ACL tree",
				Attributes: map[string]any{"acl_snapshot_id": "1-2"},
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			bulkACLChecker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/user-acl-tree/ytserver", r.URL.Path)
				assert.Equal(t, url.Values{"path": {testCase.path}, "username": {"alice"}, "permission": {"read"}}, r.URL.Query())
				w.WriteHeader(testCase.bacStatus)
				assert.NoError(t, json.NewEncoder(w).Encode(testCase.bacResponse))
			}))
			defer bulkACLChecker.Close()
			exporter := newTestExporter(t)
			exporter.bulkACLCheckerClient = newTestBulkACLCheckerClient(t, bulkACLChecker.URL)

			access, err := exporter.authorizeExportByACLTree(context.Background(), "alice", "",
				&ExportParameters{Cluster: "ytserver", Path: testCase.path})

			if testCase.expectedMessage == "" {
				require.NoError(t, err)
				require.Equal(t, testCase.expectedAccess, access)
				return
			}
			var ytError *yterrors.Error
			require.ErrorAs(t, err, &ytError)
			require.Equal(t, testCase.expectedMessage, ytError.Message)
			require.Equal(t, testCase.expectedAttributes, ytError.Attributes)
			if testCase.expectedCode != 0 {
				require.True(t, yterrors.ContainsErrorCode(err, testCase.expectedCode), err)
			}
			if testCase.expectedInnerError != nil {
				require.Len(t, ytError.InnerErrors, 1)
				require.Equal(t, testCase.expectedInnerError.Message, ytError.InnerErrors[0].Message)
				require.Equal(t, testCase.expectedInnerError.Attributes, ytError.InnerErrors[0].Attributes)
			}
		})
	}
}

func TestExportAccessTransitions(t *testing.T) {
	readableTree := testACLTree(nil, map[string]*bac_lib.ACLTree{"a": testACLTree(testAccess(true, true, true), nil)})
	denyingTree := nestedAllowTree()
	noTransitions := &AccessTransitions{Disallowed: []string{}, Reallowed: []string{}}
	for _, testCase := range []struct {
		name                 string
		aclTree              *bac_lib.ACLTree
		path                 string
		strict               bool
		maxAccessTransitions int64
		expectedTransitions  *AccessTransitions
		expectedMessage      string
		expectedAttributes   map[string]any
	}{
		{
			name:                 "non-strict export with transitions",
			aclTree:              denyingTree,
			path:                 "//home/projects",
			strict:               false,
			maxAccessTransitions: 10000,
			expectedTransitions:  &AccessTransitions{Disallowed: []string{"//home/projects/internal", "//home/projects/private"}, Reallowed: []string{"//home/projects/internal/published"}},
		},
		{
			name:                 "strict export of a readable subtree",
			aclTree:              readableTree,
			path:                 "//a",
			strict:               true,
			maxAccessTransitions: 10000,
			expectedTransitions:  noTransitions,
		},
		{
			name:                 "strict export of a subtree with denied nodes",
			aclTree:              denyingTree,
			path:                 "//home/projects",
			strict:               true,
			maxAccessTransitions: 10000,
			expectedMessage:      "Strict access log export requires read access to path and its whole subtree",
			expectedAttributes: map[string]any{
				"path":            "//home/projects",
				"strict":          true,
				"acl_snapshot_id": "1-2",
				"access_transitions": AccessTransitions{
					Disallowed: []string{"//home/projects/internal", "//home/projects/private"},
					Reallowed:  []string{"//home/projects/internal/published"},
				},
				"truncated": false,
			},
		},
		{
			name:                 "strict export of a subtree with denied nodes over max_access_transitions",
			aclTree:              denyingTree,
			path:                 "//home/projects",
			strict:               true,
			maxAccessTransitions: 1,
			expectedMessage:      "Strict access log export requires read access to path and its whole subtree",
			expectedAttributes: map[string]any{
				"path":               "//home/projects",
				"strict":             true,
				"acl_snapshot_id":    "1-2",
				"access_transitions": AccessTransitions{Disallowed: []string{"//home/projects/internal"}, Reallowed: []string{}},
				"truncated":          true,
			},
		},
		{
			name:                 "transitions over max_access_transitions",
			aclTree:              denyingTree,
			path:                 "//home/projects",
			strict:               false,
			maxAccessTransitions: 2,
			expectedMessage:      "The access transitions of path exceed max_access_transitions",
			expectedAttributes: map[string]any{
				"path":            "//home/projects",
				"strict":          false,
				"acl_snapshot_id": "1-2",
				"access_transitions": AccessTransitions{
					Disallowed: []string{"//home/projects/internal"},
					Reallowed:  []string{"//home/projects/internal/published"},
				},
				"truncated":              true,
				"max_access_transitions": int64(2),
			},
		},
		{
			name:                 "zero max_access_transitions allows an export without transitions",
			aclTree:              readableTree,
			path:                 "//a",
			strict:               false,
			maxAccessTransitions: 0,
			expectedTransitions:  noTransitions,
		},
		{
			name:                 "zero max_access_transitions rejects an export with transitions",
			aclTree:              denyingTree,
			path:                 "//home/projects",
			strict:               false,
			maxAccessTransitions: 0,
			expectedMessage:      "The access transitions of path exceed max_access_transitions",
			expectedAttributes: map[string]any{
				"path":                   "//home/projects",
				"strict":                 false,
				"acl_snapshot_id":        "1-2",
				"access_transitions":     AccessTransitions{Disallowed: []string{}, Reallowed: []string{}},
				"truncated":              true,
				"max_access_transitions": int64(0),
			},
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			transitions, err := exportAccessTransitions(&exportAccess{ACLSnapshotID: "1-2", ACLTree: testCase.aclTree},
				&ExportParameters{Cluster: "ytserver", Path: testCase.path, Strict: testCase.strict}, testCase.maxAccessTransitions)

			if testCase.expectedMessage == "" {
				require.NoError(t, err)
				require.Equal(t, testCase.expectedTransitions, transitions)
				return
			}
			var ytError *yterrors.Error
			require.ErrorAs(t, err, &ytError)
			require.Equal(t, testCase.expectedMessage, ytError.Message)
			require.Equal(t, testCase.expectedAttributes, ytError.Attributes)
		})
	}
}
