package chyt

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/ptr"

	"go.ytsaurus.tech/yt/go/guid"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

func clusterSecretsPath(cliquePath ypath.Path) ypath.Path {
	return cliquePath.Child("cluster_secrets")
}

// Only the controller may write attributes of the family root. A binding to
// immutable node IDs prevents accepting an attacker-created or copied subtree,
// even if its owner and ACL look exactly like those of a service-created node.
const clusterSecretRootsAttribute = "chyt_cluster_secret_roots"

type clusterSecretRootBinding struct {
	CliqueID  yt.NodeID `yson:"clique_id"`
	SecretsID yt.NodeID `yson:"secrets_id"`
}

func (c *Controller) clusterSecretRootsPath() ypath.Path {
	return c.root.Attr(clusterSecretRootsAttribute)
}

func clusterSecretACL(user string) []yt.ACE {
	return []yt.ACE{
		{Action: yt.ActionAllow, Subjects: []string{user, "superusers"}, Permissions: []yt.Permission{
			yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister,
		}},
		{Action: yt.ActionAllow, Subjects: []string{CHYTHTTPProxyUser}, Permissions: []yt.Permission{yt.PermissionRead}},
	}
}

func (c *Controller) hasTrustedClusterSecrets(ctx context.Context, cliquePath ypath.Path) (yt.NodeID, bool, error) {
	var cliqueID yt.NodeID
	if err := c.ytc.GetNode(ctx, cliquePath.Attr("id"), &cliqueID, nil); err != nil {
		return cliqueID, false, err
	}
	path := clusterSecretsPath(cliquePath)
	bindingPath := c.clusterSecretRootsPath().Child(cliqueID.String())
	var binding clusterSecretRootBinding
	err := c.ytc.GetNode(ctx, bindingPath, &binding, nil)
	if err != nil && !yterrors.ContainsResolveError(err) {
		return cliqueID, false, err
	}
	if err == nil && binding.CliqueID == cliqueID {
		var id yt.NodeID
		err := c.ytc.GetNode(ctx, path.SuppressSymlink().Attr("id"), &id, nil)
		if err == nil && id == binding.SecretsID {
			return cliqueID, true, nil
		}
		if err != nil && !yterrors.ContainsResolveError(err) {
			return cliqueID, false, err
		}
	}

	return cliqueID, false, nil
}

func (c *Controller) ensureClusterSecrets(ctx context.Context, cliquePath ypath.Path) error {
	cliqueID, trusted, err := c.hasTrustedClusterSecrets(ctx, cliquePath)
	if err != nil || trusted {
		return err
	}
	path := clusterSecretsPath(cliquePath)

	identity, err := c.ytc.WhoAmI(ctx, nil)
	if err != nil {
		return err
	}
	if identity.Login == CHYTHTTPProxyUser {
		return fmt.Errorf("CHYT controller and HTTP proxy must use different service identities")
	}

	// Serialize updates of the binding attribute, without locking unrelated
	// clique state. Publish a fresh, entirely private tree and its binding in
	// one transaction; never reuse untrusted pending values or descendants.
	tx, err := c.ytc.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()
	if _, err := tx.LockNode(ctx, c.root, yt.LockShared, &yt.LockNodeOptions{
		AttributeKey: ptr.String(clusterSecretRootsAttribute),
	}); err != nil {
		return err
	}
	bindings := map[string]clusterSecretRootBinding{}
	if err := tx.GetNode(ctx, c.clusterSecretRootsPath(), &bindings, nil); err != nil && !yterrors.ContainsResolveError(err) {
		return err
	}
	// Another initializer may have completed before we acquired the lock.
	if current, ok := bindings[cliqueID.String()]; ok && current.CliqueID == cliqueID {
		var id yt.NodeID
		err := tx.GetNode(ctx, path.SuppressSymlink().Attr("id"), &id, nil)
		if err == nil && id == current.SecretsID {
			return nil
		}
		if err != nil && !yterrors.ContainsResolveError(err) {
			return err
		}
	}
	if err := tx.RemoveNode(ctx, path.SuppressSymlink(), &yt.RemoveNodeOptions{Force: true, Recursive: true}); err != nil {
		return err
	}
	id, err := tx.CreateNode(ctx, path, yt.NodeMap, &yt.CreateNodeOptions{
		Attributes: map[string]any{"inherit_acl": false, "acl": clusterSecretACL(identity.Login)},
	})
	if err != nil {
		return err
	}
	for _, name := range []string{"pending", "operations"} {
		if _, err := tx.CreateNode(ctx, path.Child(name), yt.NodeMap, &yt.CreateNodeOptions{
			Attributes: map[string]any{"inherit_acl": true, "acl": []yt.ACE{}},
		}); err != nil {
			return err
		}
	}
	bindings[cliqueID.String()] = clusterSecretRootBinding{CliqueID: cliqueID, SecretsID: id}
	if err := tx.SetNode(ctx, c.clusterSecretRootsPath(), bindings, nil); err != nil {
		return err
	}
	return tx.Commit()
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
	if err := c.ensureClusterSecrets(ctx, cliquePath); err != nil {
		return err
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
		return yterrors.Err(codeClusterSecretMissing, "CHYT operation credentials are missing", yterrors.Attr("operation_id", operationID))
	}
	// A legacy process does not validate HTTP keys and needs no environment change.
	secret, err := newClusterSecret()
	if err != nil {
		return err
	}
	err = c.createClusterSecret(ctx, path, secret)
	return err
}

const (
	codeClusterSecretMissing    yterrors.ErrorCode = 800001
	clusterSecretCleanupPeriod                     = 10 * time.Minute
	clusterSecretCleanupTimeout                    = 30 * time.Second
)

func (c *Controller) scheduleClusterSecretCleanup() {
	if time.Since(c.lastClusterSecretCleanup) < clusterSecretCleanupPeriod || !c.clusterSecretCleanupRunning.CompareAndSwap(false, true) {
		return
	}
	c.lastClusterSecretCleanup = time.Now()
	go func() {
		defer c.clusterSecretCleanupRunning.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), clusterSecretCleanupTimeout)
		defer cancel()
		if err := c.cleanupClusterSecrets(ctx); err != nil {
			c.l.Warn("failed to clean up obsolete CHYT cluster credentials", log.Error(err))
		}
	}()
}

// Pending records are reused by failed start attempts and removed on successful
// publication. Removing a clique removes all of its credential documents.
func (c *Controller) cleanupClusterSecrets(ctx context.Context) error {
	var aliases []string
	if err := c.ytc.ListNode(ctx, c.root, &aliases, nil); err != nil {
		return err
	}
	for _, alias := range aliases {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.cleanupCliqueClusterSecrets(ctx, c.root.Child(alias)); err != nil && !yterrors.ContainsResolveError(err) {
			c.l.Warn("failed to clean up clique credentials", log.String("alias", alias), log.Error(err))
		}
	}
	return c.cleanupClusterSecretBindings(ctx)
}

func (c *Controller) cleanupCliqueClusterSecrets(ctx context.Context, cliquePath ypath.Path) error {
	_, trusted, err := c.hasTrustedClusterSecrets(ctx, cliquePath)
	if err != nil || !trusted {
		return err
	}
	path := clusterSecretsPath(cliquePath).Child("operations")
	exists, err := c.ytc.NodeExists(ctx, path, nil)
	if err != nil || !exists {
		return err
	}
	var operations []string
	if err := c.ytc.ListNode(ctx, path, &operations, nil); err != nil {
		return err
	}
	for _, name := range operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.cleanupClusterSecret(ctx, path.Child(name), name); err != nil {
			c.l.Warn("failed to clean up operation credentials", log.String("path", path.Child(name).String()), log.Error(err))
		}
	}
	return ctx.Err()
}

func (c *Controller) cleanupClusterSecret(ctx context.Context, path ypath.Path, name string) error {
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
		return c.ytc.RemoveNode(ctx, path, &yt.RemoveNodeOptions{Force: true})
	}
	return nil
}

func (c *Controller) cleanupClusterSecretBindings(ctx context.Context) error {
	var bindings map[string]clusterSecretRootBinding
	if err := c.ytc.GetNode(ctx, c.clusterSecretRootsPath(), &bindings, nil); err != nil {
		if yterrors.ContainsResolveError(err) {
			return nil
		}
		return err
	}
	stale := map[string]clusterSecretRootBinding{}
	for key, binding := range bindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		exists, err := c.ytc.NodeExists(ctx, ypath.Path("#"+binding.CliqueID.String()), nil)
		if err != nil {
			c.l.Warn("failed to check clique credential binding", log.Error(err))
			continue
		}
		if !exists {
			stale[key] = binding
		}
	}
	if len(stale) == 0 {
		return ctx.Err()
	}
	tx, err := c.ytc.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Abort()
	if _, err := tx.LockNode(ctx, c.root, yt.LockShared, &yt.LockNodeOptions{AttributeKey: ptr.String(clusterSecretRootsAttribute)}); err != nil {
		return err
	}
	bindings = nil
	if err := tx.GetNode(ctx, c.clusterSecretRootsPath(), &bindings, nil); err != nil {
		return err
	}
	for key, binding := range stale {
		if bindings[key] == binding {
			delete(bindings, key)
		}
	}
	if err := tx.SetNode(ctx, c.clusterSecretRootsPath(), bindings, nil); err != nil {
		return err
	}
	return tx.Commit()
}
