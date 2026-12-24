package chyt

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"

	"go.ytsaurus.tech/yt/go/guid"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

func clusterSecretsPath(cliquePath ypath.Path) ypath.Path {
	return cliquePath.Child("cluster_secrets")
}

// The clique ACL is managed by its users. Credentials must never inherit it.
func (c *Controller) ensureClusterSecrets(ctx context.Context, cliquePath ypath.Path) error {
	identity, err := c.ytc.WhoAmI(ctx, nil)
	if err != nil {
		return err
	}
	if identity.Login == CHYTHTTPProxyUser {
		return fmt.Errorf("CHYT controller and HTTP proxy must use different service identities")
	}
	path := clusterSecretsPath(cliquePath)
	acl := []yt.ACE{
		{Action: yt.ActionAllow, Subjects: []string{identity.Login, "superusers"}, Permissions: []yt.Permission{
			yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister,
		}},
		{Action: yt.ActionAllow, Subjects: []string{CHYTHTTPProxyUser}, Permissions: []yt.Permission{yt.PermissionRead}},
	}
	_, err = c.ytc.CreateNode(ctx, path, yt.NodeMap, &yt.CreateNodeOptions{
		IgnoreExisting: true,
		Attributes:     map[string]any{"inherit_acl": false, "acl": acl},
	})
	if err != nil {
		return err
	}
	// IgnoreExisting does not update attributes of an existing node.
	if err := c.ytc.SetNode(ctx, path.Attr("inherit_acl"), false, nil); err != nil {
		return err
	}
	if err := c.ytc.SetNode(ctx, path.Attr("acl"), acl, nil); err != nil {
		return err
	}
	for _, name := range []string{"pending", "operations"} {
		if _, err := c.ytc.CreateNode(ctx, path.Child(name), yt.NodeMap, &yt.CreateNodeOptions{IgnoreExisting: true}); err != nil {
			return err
		}
	}
	return nil
}

func newClusterSecret() (string, error) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return "", fmt.Errorf("generate CHYT cluster secret: %w", err)
	}
	return hex.EncodeToString(secret[:]), nil
}

// CreateNode attributes are logged by the Go SDK. Write the value as a
// SetNode body instead, inside a transaction so incomplete keys are never visible.
func (c *Controller) createClusterSecret(ctx context.Context, path ypath.Path, secret string) error {
	tx, err := c.ytc.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()
	if _, err := tx.CreateNode(ctx, path, yt.NodeDocument, nil); err != nil {
		if yterrors.ContainsAlreadyExistsError(err) {
			return nil
		}
		return err
	}
	if err := tx.SetNode(ctx, path, secret, nil); err != nil {
		return err
	}
	return tx.Commit()
}

func (c *Controller) pendingClusterSecretPath(ctx context.Context, oplet *strawberry.Oplet) (ypath.Path, error) {
	var nodeID yt.NodeID
	if err := c.ytc.GetNode(ctx, oplet.CypressNode().Attr("id"), &nodeID, nil); err != nil {
		return "", err
	}
	return clusterSecretsPath(oplet.CypressNode()).Child("pending").Child(fmt.Sprintf("%s-%d", nodeID.String(), oplet.NextIncarnationIndex())), nil
}

func (c *Controller) prepareClusterSecret(ctx context.Context, oplet *strawberry.Oplet) (string, error) {
	if err := c.ensureClusterSecrets(ctx, oplet.CypressNode()); err != nil {
		return "", err
	}
	path, err := c.pendingClusterSecretPath(ctx, oplet)
	if err != nil {
		return "", err
	}
	secret, err := newClusterSecret()
	if err != nil {
		return "", err
	}
	err = c.createClusterSecret(ctx, path, secret)
	if err != nil {
		return "", err
	}
	// A previous attempt may already have launched the operation with this key.
	if err := c.ytc.GetNode(ctx, path, &secret, nil); err != nil {
		return "", err
	}
	if len(secret) < 32 {
		return "", fmt.Errorf("invalid pending CHYT cluster credentials")
	}
	return secret, nil
}

func (c *Controller) OnOperationStarted(ctx context.Context, oplet *strawberry.Oplet, operationID yt.OperationID) error {
	secret, ok := oplet.Secrets()["CHYT_CLUSTER_SECRET"].(string)
	if !ok || len(secret) < 32 {
		return fmt.Errorf("missing prepared CHYT cluster credentials")
	}
	err := c.createClusterSecret(ctx, clusterSecretsPath(oplet.CypressNode()).Child("operations").Child(operationID.String()), secret)
	if err != nil {
		return err
	}
	pendingPath, err := c.pendingClusterSecretPath(ctx, oplet)
	if err != nil {
		return err
	}
	if err := c.ytc.RemoveNode(ctx, pendingPath, &yt.RemoveNodeOptions{Force: true}); err != nil {
		return err
	}
	previousID, _ := oplet.OperationInfo()
	if previousID != yt.NullOperationID && previousID != operationID {
		return c.ytc.RemoveNode(ctx, clusterSecretsPath(oplet.CypressNode()).Child("operations").Child(previousID.String()), &yt.RemoveNodeOptions{Force: true})
	}
	return nil
}

func (c *Controller) reconcileClusterSecret(ctx context.Context, cliquePath ypath.Path, operationID yt.OperationID, state yt.OperationState) error {
	if operationID == yt.NullOperationID {
		return nil
	}
	path := clusterSecretsPath(cliquePath).Child("operations").Child(operationID.String())
	if state.IsFinished() {
		return c.ytc.RemoveNode(ctx, path, &yt.RemoveNodeOptions{Force: true})
	}
	exists, err := c.ytc.NodeExists(ctx, path, nil)
	if err != nil || exists {
		return err
	}
	includeRuntime := true
	operation, err := c.ytc.GetOperation(ctx, operationID, &yt.GetOperationOptions{
		Attributes:     []string{"runtime_parameters"},
		IncludeRuntime: &includeRuntime,
	})
	if err != nil {
		return err
	}
	if operation.RuntimeParameters.Annotations["chyt_cluster_secret_required"] == true {
		return yterrors.Err("CHYT operation credentials are missing", yterrors.Attr("operation_id", operationID))
	}
	// A legacy process does not validate HTTP keys and needs no environment change.
	if err := c.ensureClusterSecrets(ctx, cliquePath); err != nil {
		return err
	}
	secret, err := newClusterSecret()
	if err != nil {
		return err
	}
	err = c.createClusterSecret(ctx, path, secret)
	return err
}

// Deleted clique nodes take their credentials with them. For surviving cliques,
// remove completed operation records and abandoned launch attempts.
func (c *Controller) cleanupClusterSecrets(ctx context.Context) error {
	var aliases []string
	if err := c.ytc.ListNode(ctx, c.root, &aliases, nil); err != nil {
		return err
	}
	for _, alias := range aliases {
		err := c.cleanupCliqueClusterSecrets(ctx, c.root.Child(alias))
		// A clique may be removed concurrently with this pass.
		if err != nil && !yterrors.ContainsResolveError(err) {
			return err
		}
	}
	return nil
}

func (c *Controller) cleanupCliqueClusterSecrets(ctx context.Context, cliquePath ypath.Path) error {
	path := clusterSecretsPath(cliquePath)
	exists, err := c.ytc.NodeExists(ctx, path, nil)
	if err != nil || !exists {
		return err
	}
	var operations []string
	if err := c.ytc.ListNode(ctx, path.Child("operations"), &operations, nil); err != nil {
		return err
	}
	for _, name := range operations {
		id, err := guid.ParseString(name)
		if err != nil {
			return fmt.Errorf("invalid operation ID in CHYT credential registry")
		}
		operation, err := c.ytc.GetOperation(ctx, yt.OperationID(id), &yt.GetOperationOptions{Attributes: []string{"state"}})
		missing := yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchOperation) ||
			yterrors.ContainsErrorCode(err, yterrors.CodeAPINoSuchOperation)
		if err != nil && !missing {
			return err
		}
		if missing || operation.State.IsFinished() {
			if err := c.ytc.RemoveNode(ctx, path.Child("operations").Child(name), &yt.RemoveNodeOptions{Force: true}); err != nil {
				return err
			}
		}
	}
	var pending []string
	if err := c.ytc.ListNode(ctx, path.Child("pending"), &pending, nil); err != nil {
		return err
	}
	for _, name := range pending {
		index := strings.LastIndexByte(name, '-')
		if index < 0 {
			return fmt.Errorf("invalid pending launch ID in CHYT credential registry")
		}
		exists, err := c.ytc.NodeExists(ctx, ypath.Path("#"+name[:index]), nil)
		if err != nil {
			return err
		}
		if !exists {
			if err := c.ytc.RemoveNode(ctx, path.Child("pending").Child(name), &yt.RemoveNodeOptions{Force: true}); err != nil {
				return err
			}
		}
	}
	return nil
}
