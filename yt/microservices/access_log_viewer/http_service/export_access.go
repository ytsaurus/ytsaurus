package main

import (
	"context"
	"slices"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
	bacclient "go.ytsaurus.tech/yt/microservices/bulk_acl_checker/client_go"
	bac_lib "go.ytsaurus.tech/yt/microservices/bulk_acl_checker/lib_go"
	"go.ytsaurus.tech/yt/microservices/lib/go/ytmsvc/cypresspath"
)

// AccessTransitions lists where read access of the user changes in the subtree of the export path.
type AccessTransitions struct {
	Disallowed []string `json:"disallowed" yson:"disallowed"`
	Reallowed  []string `json:"reallowed" yson:"reallowed"`
}

// exportAccess is the access of the user that authorizes an export.
type exportAccess struct {
	// FullExport is set when the export_access_log_full access control object authorizes the export; the other fields
	// are then empty.
	FullExport    bool
	ACLSnapshotID string
	ACLTree       *bac_lib.ACLTree
}

func (e *AccessLogExporter) authorizeExportByACLTree(ctx context.Context, user, callerService string, parameters *ExportParameters) (*exportAccess, error) {
	response, err := e.bulkACLCheckerClient.GetUserACLTree(ctx, &bacclient.UserACLTreeRequest{
		Cluster:         parameters.Cluster,
		Path:            parameters.Path,
		Username:        user,
		Permission:      string(yt.PermissionRead),
		MaxResponseSize: e.config.MaxACLTreeSize,
	})
	if err == nil && response.ACLTree == nil {
		err = yterrors.Err("Bulk ACL Checker returned no ACL tree", yterrors.Attr("acl_snapshot_id", response.ACLSnapshotID))
	}
	if err != nil {
		e.logger.Info("Access log export authorization checked",
			log.String("check_type", string(ExportCheckTypeBulkACLChecker)),
			log.Bool("allowed", false),
			log.Error(err),
			log.String("user", user),
			log.String("caller_service", callerService),
			log.String("cluster", parameters.Cluster),
			log.String("path", parameters.Path))
		return nil, yterrors.Err("could not get the ACL tree of the user from Bulk ACL Checker", err)
	}
	allowed := response.ACLTree.EffectiveAccess(cypresspath.Components(parameters.Path)[1:]).Object
	e.logger.Info("Access log export authorization checked",
		log.String("check_type", string(ExportCheckTypeBulkACLChecker)),
		log.Bool("allowed", allowed),
		log.String("user", user),
		log.String("caller_service", callerService),
		log.String("cluster", parameters.Cluster),
		log.String("path", parameters.Path),
		log.String("acl_snapshot_id", response.ACLSnapshotID))
	if !allowed {
		return nil, yterrors.Err("access log export requires read access to path",
			yterrors.Attr("user", user),
			yterrors.Attr("permissions", []yt.Permission{yt.PermissionRead}),
			yterrors.Attr("path", parameters.Path),
			yterrors.Attr("cluster", parameters.Cluster),
			yterrors.Attr("acl_snapshot_id", response.ACLSnapshotID))
	}
	return &exportAccess{ACLSnapshotID: response.ACLSnapshotID, ACLTree: response.ACLTree}, nil
}

// exportAccessTransitions returns the access transitions of an export that the ACL tree authorizes if the export may
// start with them: there are at most maxAccessTransitions of them, and a strict export reads the whole subtree.
func exportAccessTransitions(access *exportAccess, parameters *ExportParameters, maxAccessTransitions int64) (*AccessTransitions, error) {
	transitions, subtreeReadable, truncated := collectAccessTransitions(access.ACLTree, parameters.Path, maxAccessTransitions)
	denialAttributes := []any{
		yterrors.Attr("path", parameters.Path),
		yterrors.Attr("strict", parameters.Strict),
		yterrors.Attr("acl_snapshot_id", access.ACLSnapshotID),
		yterrors.Attr("access_transitions", transitions),
		yterrors.Attr("truncated", truncated),
	}
	// The walk starts at a readable path, so a truncated walk has already met a transition that denies read.
	if parameters.Strict && !subtreeReadable {
		return nil, yterrors.Err(append([]any{"strict access log export requires read access to path and its whole subtree"}, denialAttributes...)...)
	}
	if truncated {
		return nil, yterrors.Err(append([]any{"the access transitions of path exceed max_access_transitions",
			yterrors.Attr("max_access_transitions", maxAccessTransitions)}, denialAttributes...)...)
	}
	return &transitions, nil
}

type accessTransitionNode struct {
	parentPath string
	name       string
	aclTree    *bac_lib.ACLTree
	access     bac_lib.NodeAccess
	// inherited is the access that the node would have without its own.
	inherited  bac_lib.NodeAccess
	ownAccess  bool
	parentRead bool
}

// accessTransitionList collects transitions up to a limit; transitions that may not be shown are not counted.
type accessTransitionList struct {
	transitions     AccessTransitions
	limit           int64
	count           int64
	truncated       bool
	subtreeReadable bool
}

func (l *accessTransitionList) add(path string, read, shown bool) {
	l.subtreeReadable = l.subtreeReadable && read
	if !shown || l.truncated {
		return
	}
	if l.count == l.limit {
		l.truncated = true
		return
	}
	l.count++
	if read {
		l.transitions.Reallowed = append(l.transitions.Reallowed, path)
	} else {
		l.transitions.Disallowed = append(l.transitions.Disallowed, path)
	}
}

// collectAccessTransitions walks the subtree of path, which has read access, depth-first with children in the order
// of their names. It shows a node without read only if its parent has read, a node with read always, and a pattern
// P/* or P/*/* only if P or its parent has read. subtreeReadable reports that no transition, shown or not, denies read.
// The walk stops at the first shown transition over limit and reports truncated.
func collectAccessTransitions(tree *bac_lib.ACLTree, path string, limit int64) (AccessTransitions, bool, bool) {
	components := cypresspath.Components(path)[1:]
	start := tree
	for _, component := range components {
		if start == nil {
			break
		}
		start = start.Children[component]
	}
	list := accessTransitionList{
		transitions:     AccessTransitions{Disallowed: []string{}, Reallowed: []string{}},
		limit:           limit,
		subtreeReadable: true,
	}
	// The start of the walk is not a transition, but its patterns are; they follow the access to the start itself.
	startAccess := tree.EffectiveAccess(components)
	stack := []accessTransitionNode{{
		parentPath: path,
		aclTree:    start,
		access:     startAccess,
		inherited:  bac_lib.NodeAccess{Object: startAccess.Object, ImmediateDescendants: startAccess.Object, OtherDescendants: startAccess.Object},
	}}
	for len(stack) > 0 && !list.truncated {
		transitionNode := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		nodePath := transitionNode.parentPath
		if transitionNode.name != "" {
			nodePath = childPath(transitionNode.parentPath, transitionNode.name)
		}
		// A transition is shown where the access differs from the one implied above it: P is compared with the access
		// inherited from its ancestors, P/* with the children access that follows from P or the entries above it, and
		// P/*/* with that of P/*.
		implied := transitionNode.inherited
		if transitionNode.ownAccess && transitionNode.access.Object != implied.Object {
			list.add(nodePath, transitionNode.access.Object, transitionNode.access.Object || transitionNode.parentRead)
			ownObject := transitionNode.access.Object
			implied = bac_lib.NodeAccess{Object: ownObject, ImmediateDescendants: ownObject, OtherDescendants: ownObject}
		}
		if transitionNode.ownAccess || transitionNode.name == "" {
			childrenPattern, otherDescendantsPattern := descendantPatterns(nodePath)
			patternShown := transitionNode.access.Object || transitionNode.parentRead
			if transitionNode.access.ImmediateDescendants != implied.ImmediateDescendants {
				list.add(childrenPattern, transitionNode.access.ImmediateDescendants, patternShown)
				implied.OtherDescendants = transitionNode.access.ImmediateDescendants
			}
			if transitionNode.access.OtherDescendants != implied.OtherDescendants {
				list.add(otherDescendantsPattern, transitionNode.access.OtherDescendants, patternShown)
			}
		}
		if transitionNode.aclTree == nil {
			continue
		}
		names := make([]string, 0, len(transitionNode.aclTree.Children))
		for name := range transitionNode.aclTree.Children {
			names = append(names, name)
		}
		// The stack pops the last pushed child first.
		slices.Sort(names)
		slices.Reverse(names)
		for _, name := range names {
			aclChild := transitionNode.aclTree.Children[name]
			inherited := transitionNode.access.ChildAccess()
			transitionChild := accessTransitionNode{parentPath: nodePath, name: name, aclTree: aclChild, access: inherited, inherited: inherited}
			if aclChild.Access != nil {
				transitionChild.access, transitionChild.ownAccess, transitionChild.parentRead = *aclChild.Access, true, transitionNode.access.Object
			}
			stack = append(stack, transitionChild)
		}
	}
	slices.Sort(list.transitions.Disallowed)
	slices.Sort(list.transitions.Reallowed)
	return list.transitions, list.subtreeReadable, list.truncated
}

// descendantPatterns returns the patterns of the children and of the deeper descendants of path:
// //a -> "//a/*", "//a/*/*"; / -> "/*", "/*/*".
func descendantPatterns(path string) (string, string) {
	if path == "/" {
		return "/*", "/*/*"
	}
	return path + "/*", path + "/*/*"
}

// childPath returns the path of a child: //a, b -> //a/b; /, a -> //a.
func childPath(path, name string) string {
	if path == "/" {
		return "//" + name
	}
	return path + "/" + name
}
