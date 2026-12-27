package lib

// NodeAccess tells whether the permission of the tree applies to the node itself, to its children,
// and to the nodes two or more levels below it.
type NodeAccess struct {
	Object               bool `json:"object"`
	ImmediateDescendants bool `json:"immediate_descendants"`
	OtherDescendants     bool `json:"other_descendants"`
}

// ACLTree is a node of the ACL tree of a user; the root of the tree is the Cypress root. A node without Access
// gets ImmediateDescendants of its nearest ancestor with Access if it is a child of that ancestor, and
// OtherDescendants otherwise.
type ACLTree struct {
	Access   *NodeAccess         `json:"access,omitempty"`
	Children map[string]*ACLTree `json:"children,omitempty"`
}

// ChildAccess returns the access that a child without its own Access inherits.
func (a NodeAccess) ChildAccess() NodeAccess {
	return NodeAccess{Object: a.ImmediateDescendants, ImmediateDescendants: a.OtherDescendants, OtherDescendants: a.OtherDescendants}
}

type UserACLTreeResponse struct {
	Path          string   `json:"path"`
	ACLSnapshotID string   `json:"acl_snapshot_id"`
	ACLTree       *ACLTree `json:"acl_tree"`
}

// EffectiveAccess returns the access to the node with the given components below the root, for example
// ["home", "a"] for //home/a. Components are names in the canonical YPath escaping, as in Children.
// Without an ancestor with Access, the tree grants nothing.
func (t *ACLTree) EffectiveAccess(components []string) NodeAccess {
	var nearest *NodeAccess
	distance := 0
	node := t
	for i := 0; ; i++ {
		if node.Access != nil {
			nearest, distance = node.Access, 0
		}
		if i == len(components) {
			break
		}
		child, ok := node.Children[components[i]]
		if !ok {
			distance += len(components) - i
			break
		}
		node = child
		distance++
	}
	if nearest == nil {
		return NodeAccess{}
	}
	switch distance {
	case 0:
		return *nearest
	case 1:
		return nearest.ChildAccess()
	default:
		return NodeAccess{Object: nearest.OtherDescendants, ImmediateDescendants: nearest.OtherDescendants, OtherDescendants: nearest.OtherDescendants}
	}
}
