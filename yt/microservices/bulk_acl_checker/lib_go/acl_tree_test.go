package lib

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEffectiveAccess(t *testing.T) {
	// //a: (T, F, T); //a/b: no access; //a/b/c: (F, T, F); //a/d\/e: (F, F, F).
	tree := &ACLTree{Children: map[string]*ACLTree{
		"a": {
			Access: &NodeAccess{Object: true, ImmediateDescendants: false, OtherDescendants: true},
			Children: map[string]*ACLTree{
				"b": {Children: map[string]*ACLTree{
					"c": {Access: &NodeAccess{Object: false, ImmediateDescendants: true, OtherDescendants: false}},
				}},
				`d\/e`: {Access: &NodeAccess{Object: false, ImmediateDescendants: false, OtherDescendants: false}},
			},
		},
	}}
	for _, tt := range []struct {
		name       string
		components []string
		expected   NodeAccess
	}{
		{name: "root without access", components: nil, expected: NodeAccess{}},
		{name: "node without an ancestor with access", components: []string{"x", "y"}, expected: NodeAccess{}},
		{name: "node with access", components: []string{"a"}, expected: NodeAccess{Object: true, ImmediateDescendants: false, OtherDescendants: true}},
		{name: "child of a node with access", components: []string{"a", "b"}, expected: NodeAccess{Object: false, ImmediateDescendants: true, OtherDescendants: true}},
		{name: "missing child of a node with access", components: []string{"a", "x"}, expected: NodeAccess{Object: false, ImmediateDescendants: true, OtherDescendants: true}},
		{name: "missing grandchild of a node with access", components: []string{"a", "x", "y"}, expected: NodeAccess{Object: true, ImmediateDescendants: true, OtherDescendants: true}},
		{name: "nested access overrides the ancestor", components: []string{"a", "b", "c"}, expected: NodeAccess{Object: false, ImmediateDescendants: true, OtherDescendants: false}},
		{name: "child of nested access", components: []string{"a", "b", "c", "x"}, expected: NodeAccess{Object: true, ImmediateDescendants: false, OtherDescendants: false}},
		{name: "deep descendant of nested access", components: []string{"a", "b", "c", "x", "y", "z"}, expected: NodeAccess{Object: false, ImmediateDescendants: false, OtherDescendants: false}},
		{name: "escaped slash is one component", components: []string{"a", `d\/e`}, expected: NodeAccess{Object: false, ImmediateDescendants: false, OtherDescendants: false}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, tree.EffectiveAccess(tt.components))
		})
	}
}
