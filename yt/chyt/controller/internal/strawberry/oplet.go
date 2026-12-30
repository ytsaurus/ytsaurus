package strawberry

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/ythttp"
	"go.ytsaurus.tech/yt/go/yterrors"
)

// This enum is used to indicate changes in persistent state.
// Adding new fields and structures to state is usually a one-time action necessary for subsequent logic.
// When new changes are introduced, add the enum variable to the top of the list,
// add a verification to the needsModifyState method, and a configuration to the modifyState method.
// When subsequent versions of strawberry are released, the end of this enum will be cut off.
type persistentStateModification int

const (
	beginPersistentStateModification persistentStateModification = iota
	addYTOpControllerSnapshot
)

// AgentInfo contains information about the Agent which is needed in Oplet.
type AgentInfo struct {
	StrawberryRoot     ypath.Path
	Hostname           string
	Stage              string
	Proxy              string
	ServiceToken       string // TODO: move me somewhere
	Family             string
	OperationNamespace string
	BaseACL            []yt.ACE
	// RobotUsername is needed for a temporary workaround to add the robot to the operation acl.
	//
	// TODO(dakovalkov): remove after YT-17557
	RobotUsername                          string
	DefaultNetworkProject                  *string
	ClusterURL                             string
	UseFamilyPrefixInOpAlias               bool
	BrokenStateSignalErrorCodes            []yterrors.ErrorCode
	MaxConsecutiveBrokenStateSignalRetries int
}

func DescribeOptions(a AgentInfo, speclet Speclet) []OptionGroupDescriptor {
	return []OptionGroupDescriptor{
		{
			Title: "General",
			Options: []OptionDescriptor{
				{
					Title:        "Pool",
					Name:         "pool",
					Type:         TypePool,
					CurrentValue: speclet.Pool,
					Description:  "Name of the compute pool to start a corresponding YT operation in.",
				},
				{
					Title:        "Pool trees",
					Name:         "pool_trees",
					Type:         TypePoolTrees,
					CurrentValue: speclet.PoolTrees,
					Description: "Names of the pool trees to start a corresponding YT operation in. " +
						"If empty, the default pool tree on the cluster is used.",
				},
				{
					Title:        "Network project",
					Name:         "network_project",
					Type:         TypeString,
					CurrentValue: speclet.NetworkProject,
					DefaultValue: a.DefaultNetworkProject,
				},
				{
					Title:        "Preemption mode",
					Name:         "preemption_mode",
					Type:         TypeString,
					CurrentValue: speclet.PreemptionMode,
					DefaultValue: "normal",
					Choices:      []any{"normal", "graceful"},
					Description:  "Preemption mode for a corresponding YT operation.",
				},
				{
					Title:        "Restart on controller change",
					Name:         "restart_on_controller_change",
					Type:         TypeBool,
					CurrentValue: speclet.RestartOnControllerChange,
					DefaultValue: DefaultRestartOnControllerChange,
					Description:  "If true, automatically restart a corresponding YT operation on every controller change.",
				},
				{
					Title:        "Restart on speclet change",
					Name:         "restart_on_speclet_change",
					Type:         TypeBool,
					CurrentValue: speclet.RestartOnSpecletChange,
					DefaultValue: DefaultRestartOnSpecletChange,
					Description:  "If true, automatically restart a corresponding YT operation on every speclet change.",
				},
				{
					Title:        "Enable CPU reclaim",
					Name:         "enable_cpu_reclaim",
					Type:         TypeBool,
					CurrentValue: speclet.EnableCPUReclaim,
					DefaultValue: DefaultEnableCPUReclaim,
					Description: "If true, the job's CPU limit may be adjusted dynamically based on its CPU usage. " +
						"Generally, this option is not recommended for operations that have non-uniform CPU usage and require more CPU at peak times.",
				},
			},
		},
	}
}

type OpletOptions struct {
	AgentInfo
	Alias        string
	Controller   Controller
	Logger       log.Logger
	UserClient   yt.Client
	SystemClient yt.Client
	PassTimeout  time.Duration
}

const (
	StageUntracked = "untracked"
)

type Oplet struct {
	alias           string
	persistentState PersistentState
	infoState       InfoState

	// specletYson is a full unparsed speclet from a speclet cypress node.
	specletYson yson.RawValue
	// specletModificationTime is a modification time of the speclet cypress node.
	specletModificationTime yson.Time
	// strawberrySpeclet is a parsed part of the specletYson with general options.
	strawberrySpeclet Speclet
	// controllerSpeclet is a parsed part of the specletYson with controller specific options.
	controllerSpeclet any

	// ytOpStrawberrySpeclet is a parsed part of the persistentState.ytOpSpeclet with general options.
	ytOpStrawberrySpeclet Speclet
	// ytOpControllerSpeclet is a parsed part of the persistentState.ytOpSpeclet with controller specific options.
	ytOpControllerSpeclet any

	// secrets is a map with secrets from the corresponding cypress node.
	secrets map[string]any
	// secretsRevision is the revision of the document with secrets taken from the cypress node.
	secretsRevision yt.Revision

	// strawberryStateModificationTime is a modification time of the strawberry cypress node.
	strawberryStateModificationTime yson.Time
	// strawberryStateModificationTime is a creation time of the strawberry cypress node.
	strawberryStateCreationTime yson.Time

	// flushedPersistentState is the last flushed persistentState. It is used to detect an external
	// state change in the cypress and a local change of persistentState. It would be enough to
	// store just a hash of flushed state, but the cool reflection hash-lib is not in arcadia yet.
	flushedPersistentState PersistentState
	// flushedInfoState is the last flushed infoState. It used to detect a local change of the state
	// alongside with flushedPersistentState.
	flushedInfoState InfoState
	// flushedStateRevision is the last known revision of a cypress node where persistentState and
	// infoState are stored. It is used as a prerequisite revision during a flushPersistentState
	// phase to guarantee that we will not override the cypress state if it was changed externally.
	flushedStateRevision yt.Revision

	// pendingUpdateFromCypressNode is set when we know that the oplet cypress state has been changed
	// (e.g. from RevisionTracker) and we need to reload it from a cypress during the next pass.
	pendingUpdateFromCypressNode bool

	// brokenError is an error that led the oplet to broken state.
	// Flush persistent state is not allowed for a broken oplet because the state may be unparsed yet.
	// So this error cannot be a part of persistent or info state and cannot be flushed.
	brokenError error
	// brokenReason is a brief reason why the oplet is in broken state.
	// It contains a message from brokenError without any details like attributes and inner errors.
	brokenReason string
	// nodeDeleted is set when the oplet's cypress node has been resolved to be missing.
	// Unlike other broken reasons, this one can never be fixed by the oplet itself (there is nothing
	// left to reread), so the agent forgets such an oplet instead of keeping it broken forever.
	nodeDeleted bool

	acl        []yt.ACE
	cypressACL []yt.ACE

	// pendingScaling indicates whether oplet should be scaled during next `pass`.
	pendingScaling bool
	// targetInstanceCount is the number of jobs the oplet should be scaled to.
	targetInstanceCount int

	passTimeout time.Duration

	cypressNode  ypath.Path
	l            log.Logger
	c            Controller
	userClient   yt.Client
	systemClient yt.Client

	agentInfo AgentInfo
}

func NewOplet(options OpletOptions) *Oplet {
	oplet := &Oplet{
		alias:                        options.Alias,
		pendingUpdateFromCypressNode: true,
		cypressNode:                  options.StrawberryRoot.Child(options.Alias),
		l:                            log.With(options.Logger, log.String("alias", options.Alias)),
		c:                            options.Controller,
		userClient:                   options.UserClient,
		systemClient:                 options.SystemClient,
		agentInfo:                    options.AgentInfo,
		passTimeout:                  options.PassTimeout,
	}
	return oplet
}

func (oplet *Oplet) Alias() string {
	return oplet.alias
}

func (oplet *Oplet) NextIncarnationIndex() int {
	return oplet.persistentState.IncarnationIndex + 1
}

func (oplet *Oplet) StrawberrySpeclet() Speclet {
	return oplet.strawberrySpeclet
}

func (oplet *Oplet) ControllerSpeclet() any {
	return oplet.controllerSpeclet
}

func (oplet *Oplet) Active() bool {
	return oplet.strawberrySpeclet.ActiveOrDefault()
}

func (oplet *Oplet) Untracked() bool {
	return oplet.strawberrySpeclet.StageOrDefault() == StageUntracked && oplet.Active()
}

func (oplet *Oplet) CypressNode() ypath.Path {
	return oplet.cypressNode
}

const restartsExhaustedReason = "too many consecutive restart attempts"

// stateCorrupted returns |true| whenever the oplet state is damaged and can not be processed at all.
func (oplet *Oplet) stateCorrupted() bool {
	return oplet.brokenError != nil
}

// restartsExhausted returns |true| whenever the operation restart repeatedly failed with a permanent error
// and neither the speclet nor the secrets have been changed since then,
// so there is no point in restarting the operation again.
func (oplet *Oplet) restartsExhausted() bool {
	maxAttempts := oplet.agentInfo.MaxConsecutiveBrokenStateSignalRetries
	return maxAttempts > 0 &&
		oplet.persistentState.ConsecutiveBrokenRestartAttempts >= maxAttempts &&
		oplet.persistentState.BadRestartSpecletRevision == oplet.persistentState.SpecletRevision &&
		oplet.persistentState.BadRestartSecretsRevision == oplet.secretsRevision
}

func (oplet *Oplet) Broken() bool {
	return oplet.stateCorrupted() || oplet.restartsExhausted()
}

func (oplet *Oplet) BrokenReason() string {
	switch {
	case oplet.stateCorrupted():
		return oplet.brokenReason
	case oplet.restartsExhausted():
		return restartsExhaustedReason
	default:
		return ""
	}
}

func (oplet *Oplet) SetExceedingFailedJobsLimitFailure() {
	oplet.infoState.ExceedingFailedJobsLimit = true
}

func (oplet *Oplet) ClearExceedingFailedJobsLimitFailure() {
	oplet.infoState.ExceedingFailedJobsLimit = false
}

// JobCount returns the saved job count and whether it is known.
func (oplet *Oplet) JobCount() (int, bool) {
	if oplet.persistentState.YTOpJobCount == nil {
		return 0, false
	}
	return *oplet.persistentState.YTOpJobCount, true
}

func (oplet *Oplet) BrokenError() error {
	switch {
	case oplet.stateCorrupted():
		return oplet.brokenError
	case oplet.restartsExhausted():
		var args []any
		if oplet.infoState.Error != nil {
			args = append(args, yterrors.Attr("last_restart_error", *oplet.infoState.Error))
		}
		args = append(args,
			yterrors.Attr("consecutive_restart_attempts", oplet.persistentState.ConsecutiveBrokenRestartAttempts),
			restartsExhaustedReason)
		return yterrors.Err(args...)
	default:
		return nil
	}
}

// Inappropriate returns |true| whenever the oplet does not belong to provided agent
// or its cypress node has been deleted (e.g. removed directly or via strawberry): in both
// cases there is nothing left to reread or fix, so the oplet should be forgotten by the agent.
func (oplet *Oplet) Inappropriate() bool {
	return oplet.nodeDeleted ||
		oplet.strawberrySpeclet.FamilyOrDefault() != oplet.c.Family() ||
		oplet.strawberrySpeclet.StageOrDefault() != oplet.agentInfo.Stage
}

func (oplet *Oplet) HasYTOperation() bool {
	return oplet.persistentState.YTOpID != yt.NullOperationID &&
		!oplet.persistentState.YTOpState.IsFinished()
}

func (oplet *Oplet) UpToDateWithCypress() bool {
	return !oplet.pendingUpdateFromCypressNode
}

func (oplet *Oplet) Suspended() bool {
	return oplet.persistentState.YTOpSuspended
}

func (oplet *Oplet) OperationInfo() (yt.OperationID, yt.OperationState) {
	return oplet.persistentState.YTOpID, oplet.persistentState.YTOpState
}

func (oplet *Oplet) Secrets() map[string]any {
	return oplet.secrets
}

func (oplet *Oplet) SetSecret(secret string, value any) {
	if oplet.secrets == nil {
		oplet.secrets = make(map[string]any)
	}
	oplet.secrets[secret] = value
}

func (oplet *Oplet) OpletInfo() yson.RawValue {
	return oplet.persistentState.OpletInfo
}

type OpletState string

const (
	OpletStateActive    OpletState = "active"
	OpletStateInactive  OpletState = "inactive"
	OpletStateUntracked OpletState = "untracked"
)

func (oplet *Oplet) State() OpletState {
	if oplet.Untracked() {
		return OpletStateUntracked
	} else if oplet.Active() {
		return OpletStateActive
	} else {
		return OpletStateInactive
	}
}

type OpletHealth string

const (
	OpletHealthGood    OpletHealth = "good"
	OpletHealthPending OpletHealth = "pending"
	OpletHealthFailed  OpletHealth = "failed"
	OpletHealthUnknown OpletHealth = "unknown"
)

func (oplet *Oplet) Health() (health OpletHealth, healthReason string) {
	if oplet.Broken() {
		return OpletHealthFailed, "oplet is broken: " + oplet.BrokenReason()
	}
	if oplet.infoState.Error != nil {
		return OpletHealthFailed, "info state contains error"
	}
	if oplet.HasYTOperation() && oplet.infoState.ExceedingFailedJobsLimit {
		return OpletHealthFailed, "crash loop detected: too many jobs are simultaneously unavailable"
	}

	if ok, reason := oplet.needsRestart(); ok {
		if oplet.Untracked() {
			return OpletHealthFailed, "untracked operation is pending restart: " + reason
		} else {
			return OpletHealthPending, "operation is pending restart: " + reason
		}
	}
	if ok, reason := oplet.needsAbort(); ok {
		if oplet.Untracked() {
			return OpletHealthFailed, "untracked operation is pending abort: " + reason
		} else {
			return OpletHealthPending, "operation is pending abort: " + reason
		}
	}
	if ok, reason := oplet.needsUpdateOpParameters(); ok {
		if oplet.Untracked() {
			return OpletHealthFailed, "untracked operation is pending update op parameters: " + reason
		} else {
			return OpletHealthPending, "operation is pending update op parameters: " + reason
		}
	}

	if oplet.Active() {
		if oplet.persistentState.YTOpState == yt.StatePending {
			return OpletHealthFailed, "operation is in pending state: max running operation count is probably exceeded"
		} else if oplet.persistentState.YTOpState != yt.StateRunning {
			return OpletHealthPending, "operation is not in running state"
		}
	}

	if len(oplet.infoState.Health) == 0 {
		return OpletHealthGood, ""
	}

	return oplet.infoState.Health, oplet.infoState.HealthReason
}

func (oplet *Oplet) setBroken(reason string, args ...any) (brokenError error) {
	oplet.brokenReason = reason
	oplet.brokenError = yterrors.Err(append(args, reason)...)
	oplet.l.Debug("Oplet is broken", log.Error(oplet.brokenError))
	return oplet.brokenError
}

func (oplet *Oplet) clearBroken() {
	oplet.brokenError = nil
	oplet.brokenReason = ""
}

func (oplet *Oplet) OnCypressNodeChanged() {
	oplet.pendingUpdateFromCypressNode = true
}

func (oplet *Oplet) SetACL(acl []yt.ACE) {
	if !reflect.DeepEqual(oplet.acl, acl) {
		oplet.acl = acl
	}
}

func (oplet *Oplet) SetPendingScaling(instanceCount int) {
	oplet.targetInstanceCount = instanceCount
	oplet.pendingScaling = true
}

func (oplet *Oplet) EnsureUpdatedFromCypress(ctx context.Context) error {
	if oplet.pendingUpdateFromCypressNode {
		if err := oplet.updateFromCypressNode(ctx); err != nil {
			return err
		}
	}
	if oplet.acl == nil {
		if err := oplet.UpdateACLFromNode(ctx); err != nil {
			return err
		}
	}
	oplet.clearBroken()
	return nil
}

func (oplet *Oplet) UpdateOpStatus(ytOp *yt.OperationStatus) {
	if ytOp == nil {
		oplet.persistentState.YTOpState = yt.StateCompleted
		return
	}

	oplet.persistentState.YTOpState = ytOp.State
	oplet.infoState.YTOpStartTime = ytOp.StartTime
	oplet.infoState.YTOpFinishTime = ytOp.FinishTime
}

func (oplet *Oplet) CheckOperationLiveness(ctx context.Context) error {
	opID := oplet.persistentState.YTOpID

	if opID == yt.NullOperationID {
		return nil
	}

	oplet.l.Debug("getting operation info", log.String("operation_id", opID.String()))

	ytOp, err := oplet.systemClient.GetOperation(ctx, opID, nil)
	if containsNoSuchOperationError(err) {
		oplet.l.Info("operation with current operation id does not exist",
			log.String("operation_id", opID.String()))
		oplet.persistentState.YTOpState = yt.StateCompleted
		return nil
	}
	if err != nil {
		oplet.l.Error("error getting operation info", log.Error(err))
		oplet.setError(err)
		return err
	}

	oplet.l.Debug("operation found",
		log.String("operation_id", opID.String()),
		log.String("operation_state", string(ytOp.State)))

	oplet.UpdateOpStatus(ytOp)

	return nil
}

func (oplet *Oplet) EnsureOperationInValidState(ctx context.Context) error {
	if ok, reason := oplet.needsAbort(); ok {
		if err := oplet.abortOp(ctx, reason); err != nil {
			return err
		}
	}
	if !oplet.Active() {
		oplet.infoState.Health = OpletHealthGood
		oplet.infoState.HealthReason = ""
		return nil
	}

	if ok, reason := oplet.needsRestart(); ok {
		if err := oplet.restartOp(ctx, reason); err != nil {
			oplet.registerRestartFailure(err)
			return err
		}
	}

	ctlOpletState, err := oplet.c.CheckState(ctx, oplet)
	if err != nil {
		oplet.l.Error("error while controller check state", log.Error(err))
		oplet.infoState.Health = OpletHealthUnknown
		oplet.infoState.HealthReason = fmt.Sprintf("check state failed with error: %s", err)
		return err
	}
	oplet.infoState.Health = ctlOpletState.Health
	oplet.infoState.HealthReason = ctlOpletState.Reason

	if ctlOpletState.NeedsRestart {
		if err := oplet.restartOp(ctx, "controller decided to restart the oplet"); err != nil {
			oplet.registerRestartFailure(err)
			return err
		}
	}

	if ok, reason := oplet.needsUpdateOpParameters(); ok {
		if err := oplet.updateOpParameters(ctx, reason); err != nil {
			return err
		}
	}

	if ok, reason := oplet.needsSuspend(); ok {
		if err := oplet.suspendOp(ctx, reason); err != nil {
			return err
		}
	}
	if ok, reason := oplet.needsResume(); ok {
		if err := oplet.resumeOp(ctx, reason); err != nil {
			return err
		}
	}
	if mod := oplet.needsModifyState(); mod != beginPersistentStateModification {
		if err := oplet.modifyPersistentState(ctx, mod); err != nil {
			return err
		}
	}

	return nil
}

func (oplet *Oplet) EnsurePersistentStateFlushed(ctx context.Context) (err error) {
	if oplet.needFlushPersistentState() {
		for {
			err = oplet.flushPersistentState(ctx)
			if !yterrors.ContainsErrorCode(err, yterrors.CodePrerequisiteCheckFailed) {
				break
			}
			err = oplet.updateFromCypressNode(ctx)
			if err != nil {
				return err
			}
		}
	}
	return err
}

func (oplet *Oplet) needFlushPersistentState() bool {
	return !reflect.DeepEqual(oplet.persistentState, oplet.flushedPersistentState) ||
		!reflect.DeepEqual(oplet.infoState, oplet.flushedInfoState)
}

func (oplet *Oplet) setError(err error) {
	if err == nil {
		oplet.clearError()
		return
	}

	oplet.l.Debug("oplet is in error state", log.Error(err))
	stringError := err.Error()
	oplet.infoState.Error = &stringError
}

func (oplet *Oplet) clearError() {
	oplet.infoState.Error = nil
}

func (oplet *Oplet) needsRestart() (needsRestart bool, reason string) {
	if !oplet.Active() {
		return false, "oplet is in inactive state"
	}
	if !oplet.HasYTOperation() {
		return true, "oplet does not have running yt operation"
	}
	if oplet.strawberrySpeclet.RestartOnSpecletChangeOrDefault() {
		cDiff := specletDiff(oplet.ytOpControllerSpeclet, oplet.controllerSpeclet)
		if len(cDiff) != 0 {
			oplet.l.Debug("speclet diff", log.Any("diff", cDiff))
			return true, "speclet changed"
		}

		sDiff := specletDiff(oplet.strawberrySpeclet.RestartRequiredOptions, oplet.ytOpStrawberrySpeclet.RestartRequiredOptions)
		if len(sDiff) != 0 {
			oplet.l.Debug("strawberry speclet diff", log.Any("diff", sDiff))
			return true, "strawberry speclet changed"
		}
	}
	if oplet.strawberrySpeclet.MinSpecletRevision > oplet.persistentState.YTOpSpecletRevision {
		if oplet.strawberrySpeclet.MinSpecletRevision > oplet.persistentState.SpecletRevision {
			oplet.l.Warn("min speclet revision is greater than last seen speclet revision; "+
				"it can lead to infinite operation restart",
				log.UInt64("min_speclet_revision", uint64(oplet.strawberrySpeclet.MinSpecletRevision)),
				log.UInt64("last_seen_speclet_revision", uint64(oplet.persistentState.SpecletRevision)))
		}
		return true, "min speclet revision is unsatisfied"
	}
	if oplet.secretsRevision != oplet.persistentState.YTOpSecretsRevision {
		return true, "secrets changed"
	}
	if oplet.strawberrySpeclet.RestartOnControllerChangeOrDefault() && oplet.persistentState.YTOpControllerSnapshot != nil {
		outdated, err := oplet.c.IsControllerSnapshotOutdated(oplet.persistentState.YTOpControllerSnapshot, oplet)
		if err != nil {
			oplet.l.Error("failed to compare controller snapshots", log.Error(err))
		} else if outdated {
			return true, "controller snapshot changed"
		}
	}
	return false, "up to date"
}

func (oplet *Oplet) registerRestartFailure(err error) {
	if !containsAnyErrorCode(err, oplet.agentInfo.BrokenStateSignalErrorCodes) {
		oplet.persistentState.ConsecutiveBrokenRestartAttempts = 0
		return
	}

	// The speclet or the secrets have been changed since the last failed restart,
	// so we are trying to start the operation with a new configuration
	// and the old counter can be reset.
	if oplet.persistentState.BadRestartSpecletRevision != oplet.persistentState.SpecletRevision ||
		oplet.persistentState.BadRestartSecretsRevision != oplet.secretsRevision {
		oplet.persistentState.ConsecutiveBrokenRestartAttempts = 0
		oplet.persistentState.BadRestartSpecletRevision = oplet.persistentState.SpecletRevision
		oplet.persistentState.BadRestartSecretsRevision = oplet.secretsRevision
	}

	oplet.persistentState.ConsecutiveBrokenRestartAttempts++

	oplet.l.Warn("restart failed with a permanent error", log.Error(err),
		log.Int("consecutive_bad_restart_failures", oplet.persistentState.ConsecutiveBrokenRestartAttempts))

	if oplet.restartsExhausted() {
		oplet.l.Warn("restart repeatedly failed with a permanent error, oplet is broken",
			log.String("reason", restartsExhaustedReason),
			log.Int("consecutive_bad_restart_failures", oplet.persistentState.ConsecutiveBrokenRestartAttempts))
	}
}

func (oplet *Oplet) needsUpdateOpParameters() (needsUpdate bool, reason string) {
	if !oplet.Active() {
		return false, "oplet is in inactive state"
	}
	if !oplet.HasYTOperation() {
		return false, "oplet does not have running yt operation"
	}
	if !reflect.DeepEqual(oplet.getOpACL(), oplet.persistentState.YTOpACL) {
		return true, "acl changed"
	}
	if !reflect.DeepEqual(oplet.strawberrySpeclet.Pool, oplet.persistentState.YTOpPool) {
		return true, "pool changed"
	}
	if oplet.pendingScaling && oplet.targetInstanceCount != 0 {
		return true, "oplet must be scaled"
	}
	return false, "up to date"
}

func (oplet *Oplet) needsAbort() (needsAbort bool, reason string) {
	if !oplet.HasYTOperation() {
		return false, "oplet does not have running yt operation"
	}
	if !oplet.strawberrySpeclet.ActiveOrDefault() {
		return true, "oplet is in inactive state"
	}
	if oplet.strawberrySpeclet.StageOrDefault() != StageUntracked && oplet.strawberrySpeclet.Pool == nil {
		return true, "pool is not set"
	}
	return false, "up to date"
}

func (oplet *Oplet) needsSuspend() (needsSuspend bool, reason string) {
	if !oplet.HasYTOperation() {
		return false, "oplet does not have running yt operation"
	}
	if !oplet.Active() {
		return false, "oplet is in inactive state"
	}
	if oplet.pendingScaling && oplet.targetInstanceCount == 0 {
		return true, "pending scaling is set to 0"
	}
	return false, "up to date"
}

func (oplet *Oplet) needsResume() (needsResume bool, reason string) {
	if !oplet.HasYTOperation() {
		return false, "oplet does not have running yt operation"
	}
	if !oplet.Active() {
		return false, "oplet is in inactive state"
	}
	if oplet.strawberrySpeclet.ResumeMarker != oplet.persistentState.ResumeMarker {
		return true, "resume marker changed"
	}
	return false, "up to date"
}

func (oplet *Oplet) needsModifyState() persistentStateModification {
	if oplet.persistentState.YTOpControllerSnapshot == nil {
		return addYTOpControllerSnapshot
	}

	return beginPersistentStateModification
}

func (oplet *Oplet) modifyPersistentState(ctx context.Context, mod persistentStateModification) error {
	if mod >= addYTOpControllerSnapshot {
		snapshot, err := oplet.c.GetControllerSnapshot()
		if err != nil {
			oplet.l.Error("failed to get controller snapshot", log.Error(err))
			return err
		}
		oplet.persistentState.YTOpControllerSnapshot = snapshot
	}

	return nil
}

func integerAsInt(value any) (int, bool) {
	var n uint64
	switch v := value.(type) {
	case int:
		n = uint64(v)
	case int64:
		n = uint64(v)
	case uint64:
		n = v
	case *uint64:
		if v == nil {
			return 0, false
		}
		n = *v
	default:
		return 0, false
	}
	if n > uint64(^uint(0)>>1) {
		return 0, false
	}
	return int(n), true
}

func (oplet *Oplet) needsBackoff() bool {
	return oplet.persistentState.BackoffUntil.After(time.Now())
}

func (oplet *Oplet) increaseBackoff() {
	backoffDuration := oplet.persistentState.BackoffDuration
	if backoffDuration == 0 {
		backoffDuration = initialBackoffDuration
	}

	oplet.persistentState.BackoffUntil = time.Now().Add(backoffDuration)

	backoffDuration = time.Duration(float64(backoffDuration) * exponentialBackoffFactor)
	if backoffDuration >= maxBackoffDuration {
		backoffDuration = maxBackoffDuration
	}
	oplet.persistentState.BackoffDuration = backoffDuration
}

func (oplet *Oplet) resetBackoff() {
	oplet.persistentState.BackoffUntil = time.Time{}
	oplet.persistentState.BackoffDuration = time.Duration(0)
}

var CypressStateAttributes = []string{
	"strawberry_persistent_state",
	"strawberry_info_state",
	"revision",
	"content_revision",
	"creation_time",
	"modification_time",
	"value",
}

func (oplet *Oplet) updateFromCypressNode(ctx context.Context) error {
	oplet.l.Info("updating strawberry operations state from cypress",
		log.UInt64("state_revision", uint64(oplet.flushedStateRevision)),
		log.UInt64("speclet_revision", uint64(oplet.persistentState.SpecletRevision)))

	var node yson.RawValue

	err := oplet.systemClient.GetNode(ctx, oplet.cypressNode, &node, &yt.GetNodeOptions{
		Attributes: append(CypressStateAttributes, "acl"),
	})

	if yterrors.ContainsResolveError(err) {
		oplet.nodeDeleted = true
		return oplet.setBroken("cypress state does not exist", err)
	} else if err != nil {
		oplet.l.Error("failed to get operation state from cypress", log.Error(err))
		return err
	}

	oplet.pendingUpdateFromCypressNode = false

	return oplet.updateFromYsonNode(node)
}

func (oplet *Oplet) updateFromYsonNode(nodeValue yson.RawValue) error {
	initialUpdate := oplet.flushedStateRevision == 0

	var node struct {
		PersistentState  PersistentState `yson:"strawberry_persistent_state,attr"`
		InfoState        InfoState       `yson:"strawberry_info_state,attr"`
		ACL              []yt.ACE        `yson:"acl,attr"`
		Revision         yt.Revision     `yson:"revision,attr"`
		CreationTime     yson.Time       `yson:"creation_time,attr"`
		ModificationTime yson.Time       `yson:"modification_time,attr"`
		Speclet          *struct {
			Value            yson.RawValue `yson:"value,attr"`
			ModificationTime yson.Time     `yson:"modification_time,attr"`
			Revision         yt.Revision   `yson:"revision,attr"`
		} `yson:"speclet"`
		Secrets *struct {
			Value    yson.RawValue `yson:"value,attr"`
			Revision yt.Revision   `yson:"content_revision,attr"`
		} `yson:"secrets"`
	}

	err := yson.Unmarshal(nodeValue, &node)
	if err != nil {
		return oplet.setBroken("failed to parse cypress state node", err)
	}

	// Validate operation node.

	if node.Speclet == nil {
		return oplet.setBroken("speclet node is missing")
	}

	if node.Speclet.Value == nil {
		return oplet.setBroken("speclet node is empty")
	}

	var strawberrySpeclet Speclet
	err = yson.Unmarshal(node.Speclet.Value, &strawberrySpeclet)
	if err != nil {
		return oplet.setBroken("failed to parse strawberry speclet from node",
			err,
			yterrors.Attr("speclet_yson", node.Speclet.Value),
			yterrors.Attr("speclet_revision", uint64(node.Speclet.Revision)))
	}

	controllerSpeclet, err := oplet.c.ParseSpeclet(node.Speclet.Value)
	if err != nil {
		return oplet.setBroken("failed to parse controller speclet from node",
			err,
			yterrors.Attr("speclet_yson", string(node.Speclet.Value)),
			yterrors.Attr("speclet_revision", uint64(node.Speclet.Revision)))
	}

	var secrets map[string]any
	var secretsRevision yt.Revision
	if node.Secrets != nil {
		err = yson.Unmarshal(node.Secrets.Value, &secrets)
		if err != nil {
			return oplet.setBroken("failed to parse secrets from node",
				yterrors.Attr("secrets_revision", uint64(node.Secrets.Revision)))
		}
		secretsRevision = node.Secrets.Revision
	}

	// No errors may be returned below this line.
	oplet.l.Debug("state collected and validated")

	// Handle persistent state change.
	if !reflect.DeepEqual(node.PersistentState, oplet.flushedPersistentState) {
		if !initialUpdate {
			oplet.l.Info("cypress persistent state change detected; loading it",
				log.UInt64("flushed_state_revision", uint64(oplet.flushedStateRevision)),
				log.UInt64("cypress_state_revision", uint64(node.Revision)))

			if !reflect.DeepEqual(oplet.persistentState, oplet.flushedPersistentState) {
				oplet.l.Warn("cypress and local state conflict detected; local state will be overridden",
					log.UInt64("flushed_state_revision", uint64(oplet.flushedStateRevision)),
					log.UInt64("cypress_state_revision", uint64(node.Revision)))
			}
		}
		oplet.persistentState = node.PersistentState
		oplet.flushedPersistentState = node.PersistentState
		err := yson.Unmarshal(oplet.persistentState.YTOpSpeclet, &oplet.ytOpStrawberrySpeclet)
		if err != nil {
			oplet.l.Warn("failed to parse strawberry speclet from persistent state",
				log.Error(err),
				log.Binary("yt_op_speclet", oplet.persistentState.YTOpSpeclet))
			oplet.ytOpStrawberrySpeclet = Speclet{}
			err = nil
		}
		oplet.ytOpControllerSpeclet, err = oplet.c.ParseSpeclet(oplet.persistentState.YTOpSpeclet)
		if err != nil {
			oplet.l.Warn("failed to parse controller speclet from persistent state",
				log.Error(err),
				log.Binary("yt_op_speclet", oplet.persistentState.YTOpSpeclet))
			oplet.ytOpControllerSpeclet = nil
			err = nil
		}
	}

	oplet.secrets = secrets
	oplet.secretsRevision = secretsRevision

	oplet.infoState = node.InfoState
	oplet.flushedInfoState = node.InfoState
	oplet.flushedStateRevision = node.Revision
	oplet.cypressACL = node.ACL

	oplet.specletYson = node.Speclet.Value
	oplet.persistentState.SpecletRevision = node.Speclet.Revision
	oplet.strawberryStateModificationTime = node.ModificationTime
	oplet.strawberryStateCreationTime = node.CreationTime
	oplet.specletModificationTime = node.Speclet.ModificationTime
	oplet.strawberrySpeclet = strawberrySpeclet
	oplet.controllerSpeclet = controllerSpeclet

	oplet.l.Info("strawberry operation state updated from cypress",
		log.UInt64("state_revision", uint64(oplet.flushedStateRevision)),
		log.UInt64("speclet_revision", uint64(oplet.persistentState.SpecletRevision)))

	return nil
}

func (oplet *Oplet) LoadFromYsonNode(node yson.RawValue, acl []yt.ACE) error {
	// Assume that the provided yson node is a freshly loaded state from cypress,
	// do not need to update from cypress once again.
	oplet.pendingUpdateFromCypressNode = false

	if err := oplet.updateFromYsonNode(node); err != nil {
		return err
	}
	if acl == nil {
		return oplet.setBroken("acl node is missing")
	}
	oplet.SetACL(acl)
	return nil
}

func (oplet *Oplet) getACLFromNode(ctx context.Context) (acl []yt.ACE, err error) {
	aclPath := AccessControlNamespacesPath.JoinChild(oplet.c.Family(), oplet.alias).Attr("principal_acl")
	err = oplet.systemClient.GetNode(ctx, aclPath, &acl, nil)
	return
}

func (oplet *Oplet) UpdateACLFromNode(ctx context.Context) error {
	oplet.l.Info("updating acl from access node")

	acl, err := oplet.getACLFromNode(ctx)
	if yterrors.ContainsResolveError(err) {
		return oplet.setBroken("acl node is missing", err)
	} else if err != nil {
		oplet.l.Error("error getting acl from access node")
		return err
	}

	oplet.SetACL(acl)

	oplet.l.Info("acl updated from access node")

	return nil
}

func (oplet *Oplet) reconcileCypressACL(ctx context.Context) {
	if oplet.pendingUpdateFromCypressNode {
		if err := oplet.updateFromCypressNode(ctx); err != nil || oplet.Inappropriate() {
			return
		}
		if reflect.DeepEqual(oplet.cypressACL, oplet.acl) {
			return
		}
	}

	oplet.pendingUpdateFromCypressNode = true
	err := oplet.systemClient.SetNode(ctx, oplet.cypressNode.Attr("acl"), oplet.acl, &yt.SetNodeOptions{
		PrerequisiteOptions: &yt.PrerequisiteOptions{
			Revisions: []yt.PrerequisiteRevision{
				{
					Path:     oplet.cypressNode,
					Revision: oplet.flushedStateRevision,
				},
			},
		},
	})
	if err != nil {
		oplet.l.Error("error updating strawberry acl", log.Error(err))
	}
}

func (oplet *Oplet) abortOp(ctx context.Context, reason string) error {
	oplet.l.Info("aborting operation", log.String("reason", reason))

	err := oplet.systemClient.AbortOperation(
		ctx,
		yt.OperationID(oplet.persistentState.YTOpID),
		&yt.AbortOperationOptions{})

	if err == nil || containsNoSuchOperationError(err) {
		oplet.persistentState.YTOpState = yt.StateAborted
	} else {
		oplet.setError(err)
	}
	return err
}

func (oplet *Oplet) suspendOp(ctx context.Context, reason string) error {
	oplet.l.Info("suspending operation", log.String("reason", reason))

	err := oplet.systemClient.SuspendOperation(
		ctx,
		oplet.persistentState.YTOpID,
		&yt.SuspendOperationOptions{AbortRunningJobs: true},
	)
	if err != nil {
		oplet.setError(err)
	} else {
		oplet.persistentState.YTOpSuspended = true
		oplet.pendingScaling = false
	}
	return err
}

func (oplet *Oplet) resumeOp(ctx context.Context, reason string) error {
	oplet.l.Info("resuming operation", log.String("reason", reason))

	err := oplet.systemClient.ResumeOperation(
		ctx,
		oplet.persistentState.YTOpID,
		nil,
	)
	if err != nil {
		if yterrors.ContainsErrorCode(err, yterrors.CodeInvalidOperationState) {
			oplet.l.Warn("operation cannot be resumed from its current state")
		} else {
			oplet.setError(err)
			return err
		}
	}

	oplet.persistentState.YTOpSuspended = false
	oplet.persistentState.ResumeMarker = oplet.strawberrySpeclet.ResumeMarker

	return nil
}

func (oplet *Oplet) getOpACL() (acl []yt.ACE) {
	if oplet.agentInfo.RobotUsername != "" {
		acl = []yt.ACE{
			yt.ACE{
				Action:      yt.ActionAllow,
				Subjects:    []string{oplet.agentInfo.RobotUsername},
				Permissions: []yt.Permission{yt.PermissionRead, yt.PermissionManage},
			},
		}
	}
	for _, ace := range oplet.agentInfo.BaseACL {
		var permissions []yt.Permission
		for _, permission := range ace.Permissions {
			if permission == yt.PermissionRead || permission == yt.PermissionManage {
				permissions = append(permissions, permission)
			}
		}
		if len(permissions) > 0 {
			acl = append(acl, yt.ACE{
				Action:      ace.Action,
				Subjects:    ace.Subjects,
				Permissions: permissions,
			})
		}
	}
	readACL := toOperationACL(oplet.acl)
	if readACL != nil {
		acl = append(acl, readACL...)
	}
	return
}

func (oplet *Oplet) getUserClient() (yt.Client, error) {
	client, err := ythttp.NewClient(
		&yt.Config{
			Proxy:             oplet.agentInfo.Proxy,
			Token:             oplet.agentInfo.ServiceToken,
			ImpersonationUser: oplet.persistentState.Creator,
		},
	)
	if err != nil {
		oplet.setError(err)
		return nil, err
	}
	return client, nil
}

// TODO(iharbychyk): add new package for strawberry-specific error codes
const CodePoolIsNotSet yterrors.ErrorCode = 800000

func (oplet *Oplet) operationStartChecksum(controllerSnapshot, preparedOpletInfo yson.RawValue) (string, error) {
	encoder := NewYsonHashEncoder()
	var snapshot, opletInfo any
	if len(controllerSnapshot) > 0 {
		snapshot = controllerSnapshot
	}
	if len(preparedOpletInfo) > 0 {
		opletInfo = preparedOpletInfo
	}

	// These key incarnation properties identify changes in oplet state that prevent adoption.
	for _, value := range []any{
		oplet.persistentState.SpecletRevision,
		oplet.specletYson,
		oplet.secretsRevision,
		snapshot,
		opletInfo,
	} {
		if err := encoder.Encode(value); err != nil {
			return "", err
		}
	}
	return encoder.Sum(), nil
}

func (oplet *Oplet) MatchesNextIncarnation(op *yt.OperationStatus) bool {
	incarnation, ok := integerAsInt(op.RuntimeParameters.Annotations["strawberry_incarnation"])
	return ok && incarnation == oplet.NextIncarnationIndex()
}

func (oplet *Oplet) getOperationByAlias(ctx context.Context, alias string) (*yt.OperationStatus, error) {
	includeRuntime := true
	op, err := oplet.systemClient.GetOperationByAlias(ctx, alias, &yt.GetOperationOptions{
		Attributes: []string{
			"id", "state", "start_time", "finish_time", "suspended", "runtime_parameters",
		},
		IncludeRuntime: &includeRuntime,
	})
	if containsNoSuchOperationError(err) {
		return nil, nil
	}
	return op, err
}

func (oplet *Oplet) restartOp(ctx context.Context, reason string) (err error) {
	defer func() { oplet.setError(err) }()

	oplet.l.Info("restarting operation",
		log.Int("next_incarnation_index", oplet.NextIncarnationIndex()),
		log.String("reason", reason))

	if oplet.strawberrySpeclet.Pool == nil && oplet.strawberrySpeclet.StageOrDefault() != StageUntracked {
		return yterrors.Err(CodePoolIsNotSet, "can't run operation because pool is not set")
	}

	if oplet.passTimeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(
			ctx, oplet.passTimeout,
			yterrors.Err("operation restarting took significant time and was timeouted",
				yterrors.Attr("timeout", oplet.passTimeout)))
		defer cancel()
	}

	controllerSnapshot, err := oplet.c.GetControllerSnapshot()
	if err != nil {
		return err
	}

	prepared, err := oplet.c.Prepare(ctx, oplet)
	if err != nil {
		return err
	}

	spec := prepared.Spec

	checksum, err := oplet.operationStartChecksum(controllerSnapshot, prepared.OpletInfo)
	if err != nil {
		return err
	}

	// Extend our own annotations and description by controller's annotation and description.
	strawberryAnnotations := oplet.OpAnnotations(checksum)
	for k, v := range strawberryAnnotations {
		prepared.Annotations[k] = v
	}
	strawberryDescription := oplet.OpDescription()
	for k, v := range strawberryDescription {
		prepared.Description[k] = v
	}

	// TODO(gudqeit): move speclet patching to a separate method.
	spec["annotations"] = prepared.Annotations
	spec["description"] = prepared.Description

	operationAlias := "*" + oplet.alias
	if oplet.agentInfo.UseFamilyPrefixInOpAlias {
		operationAlias = "*" + oplet.c.Family() + OpAliasFamilyDelimiter + oplet.alias
	}
	spec["alias"] = operationAlias

	if oplet.strawberrySpeclet.Pool != nil {
		spec["pool"] = *oplet.strawberrySpeclet.Pool
	}

	if len(oplet.strawberrySpeclet.PoolTrees) > 0 {
		spec["pool_trees"] = oplet.strawberrySpeclet.PoolTrees
	}

	if oplet.strawberrySpeclet.PreemptionMode != nil {
		spec["preemption_mode"] = *oplet.strawberrySpeclet.PreemptionMode
	}
	spec["job_cpu_monitor"] = map[string]any{
		"enable_cpu_reclaim": oplet.strawberrySpeclet.EnableCPUReclaimOrDefault(),
	}

	networkProject := oplet.agentInfo.DefaultNetworkProject
	if oplet.strawberrySpeclet.NetworkProject != nil {
		networkProject = oplet.strawberrySpeclet.NetworkProject
	}

	var jobCount *int
	if _, ok := spec["tasks"]; ok {
		tasks, ok := spec["tasks"].(map[string]any)
		if !ok {
			return yterrors.Err("tasks type is not 'map'",
				yterrors.Attr("tasks", spec["tasks"]),
				yterrors.Attr("type", reflect.TypeOf(spec["tasks"]).String()))
		}
		totalJobCount := 0
		for key := range tasks {
			task, ok := tasks[key].(map[string]any)
			if !ok {
				return yterrors.Err("task type is not 'map'",
					yterrors.Attr("task_name", key),
					yterrors.Attr("task", tasks[key]),
					yterrors.Attr("type", reflect.TypeOf(tasks[key]).String()))
			}
			count, ok := integerAsInt(task["job_count"])
			if !ok {
				return yterrors.Err("invalid task job_count",
					yterrors.Attr("task_name", key),
					yterrors.Attr("job_count", task["job_count"]))
			}
			totalJobCount += count
			if networkProject != nil {
				task["network_project"] = *networkProject
			}
			if oplet.strawberrySpeclet.LayerPaths != nil {
				task["layer_paths"] = oplet.strawberrySpeclet.LayerPaths
			}
		}
		jobCount = &totalJobCount
	}

	spec["secure_vault"] = oplet.Secrets()

	opACL := oplet.getOpACL()
	spec["acl"] = opACL
	spec["add_authenticated_user_to_acl"] = false

	if oplet.HasYTOperation() {
		if err := oplet.abortOp(ctx, "operation restart"); err != nil {
			return err
		}
	}

	var ytClientForOpStart yt.Client
	if prepared.RunAsUser {
		ytClientForOpStart, err = oplet.getUserClient()
		if err != nil {
			return err
		}
	} else {
		ytClientForOpStart = oplet.systemClient
	}

	var adoptedOp *yt.OperationStatus
	opID, err := ytClientForOpStart.StartOperation(ctx, yt.OperationVanilla, spec, nil)
	if yterrors.ContainsMessageRE(err, aliasAlreadyUsedRE) {
		op, lookupErr := oplet.getOperationByAlias(ctx, operationAlias)
		if lookupErr != nil {
			return lookupErr
		}
		if op != nil && !op.State.IsFinished() {
			if oplet.MatchesNextIncarnation(op) && op.RuntimeParameters.Annotations["strawberry_start_checksum"] == checksum {
				opID, err = op.ID, nil
				adoptedOp = op
				opACL = op.RuntimeParameters.ACL
			} else {
				if err := oplet.systemClient.AbortOperation(ctx, op.ID, nil); err != nil {
					return err
				}
			}
		}
		if adoptedOp == nil {
			opID, err = ytClientForOpStart.StartOperation(ctx, yt.OperationVanilla, spec, nil)
		}
	}

	if err != nil {
		return err
	}

	if observer, ok := oplet.c.(OperationStartObserver); ok {
		if err := observer.OnOperationStarted(ctx, oplet, opID); err != nil {
			return err
		}
	}

	oplet.persistentState.OpletInfo = prepared.OpletInfo
	oplet.persistentState.YTOpID = opID
	if adoptedOp != nil {
		oplet.UpdateOpStatus(adoptedOp)
		oplet.persistentState.YTOpSuspended = adoptedOp.Suspended
	} else {
		oplet.persistentState.YTOpState = yt.StateInitializing
		oplet.persistentState.YTOpSuspended = false
		oplet.infoState.YTOpStartTime = yson.Time{}
		oplet.infoState.YTOpFinishTime = yson.Time{}
	}
	oplet.persistentState.YTOpJobCount = jobCount

	oplet.persistentState.ResumeMarker = oplet.strawberrySpeclet.ResumeMarker
	oplet.persistentState.YTOpSpeclet = oplet.specletYson
	oplet.persistentState.YTOpSpecletRevision = oplet.persistentState.SpecletRevision
	oplet.persistentState.YTOpSecretsRevision = oplet.secretsRevision
	oplet.persistentState.YTOpControllerSnapshot = controllerSnapshot
	oplet.persistentState.ConsecutiveBrokenRestartAttempts = 0

	oplet.persistentState.YTOpACL = opACL
	oplet.persistentState.YTOpPool = oplet.strawberrySpeclet.Pool
	oplet.persistentState.YTOpPoolTrees = oplet.strawberrySpeclet.PoolTrees

	oplet.persistentState.IncarnationIndex++

	oplet.ytOpStrawberrySpeclet = oplet.strawberrySpeclet
	oplet.ytOpControllerSpeclet = oplet.controllerSpeclet
	oplet.ClearExceedingFailedJobsLimitFailure()

	oplet.l.Info("operation started",
		log.String("alias", oplet.alias),
		log.String("operation_id", opID.String()),
		log.Int("incarnation_index", oplet.persistentState.IncarnationIndex))

	return nil
}

func (oplet *Oplet) updateOpParameters(ctx context.Context, reason string) error {
	oplet.l.Info("updating operation parameters", log.String("reason", reason))

	opACL := oplet.getOpACL()
	params := map[string]any{
		"acl":  opACL,
		"pool": oplet.strawberrySpeclet.Pool,
	}

	if oplet.pendingScaling && oplet.targetInstanceCount != 0 {
		var effectivePoolTrees []string
		if len(oplet.strawberrySpeclet.PoolTrees) > 0 {
			effectivePoolTrees = oplet.strawberrySpeclet.PoolTrees
		} else {
			var defaultPoolTree string
			err := oplet.systemClient.GetNode(ctx, ypath.Path("//sys/pool_trees/@default_tree"), &defaultPoolTree, nil)
			if err != nil {
				oplet.l.Error("error retrieving default pool_tree", log.Error(err))
				oplet.setError(err)
				return err
			}
			effectivePoolTrees = []string{defaultPoolTree}
		}

		schedOptionsPerTree := make(map[string]any)
		for _, pTree := range effectivePoolTrees {
			schedOptionsPerTree[pTree] = map[string]any{
				"resource_limits": map[string]any{
					"user_slots": oplet.targetInstanceCount,
				},
			}
		}
		params["scheduling_options_per_pool_tree"] = schedOptionsPerTree
	}

	err := oplet.systemClient.UpdateOperationParameters(
		ctx,
		oplet.persistentState.YTOpID,
		params,
		nil)

	if err != nil {
		oplet.l.Error("error updating operation parameters", log.Error(err))
		oplet.setError(err)
		return err
	}

	oplet.l.Info("operation parameters updated")

	oplet.persistentState.YTOpACL = opACL
	oplet.persistentState.YTOpPool = oplet.strawberrySpeclet.Pool

	oplet.pendingScaling = false

	return nil
}

func (oplet *Oplet) flushPersistentState(ctx context.Context) error {
	oplet.l.Info("flushing new operation's state",
		log.UInt64("flushed_state_revision", uint64(oplet.flushedStateRevision)))

	// Sanity check, should never happen.
	if oplet.stateCorrupted() {
		return yterrors.Err("cannot flush persistent state of broken oplet",
			yterrors.Attr("broken_reason", oplet.brokenReason))
	}

	annotation := oplet.CypAnnotation()

	// Always override controller's address on flush.
	oplet.infoState.Controller.Address = oplet.agentInfo.Hostname

	err := oplet.systemClient.MultisetAttributes(
		ctx,
		oplet.cypressNode.Attrs(),
		map[string]any{
			"strawberry_persistent_state": oplet.persistentState,
			"strawberry_info_state":       oplet.infoState,
			"annotation":                  annotation,
		},
		&yt.MultisetAttributesOptions{
			PrerequisiteOptions: &yt.PrerequisiteOptions{
				Revisions: []yt.PrerequisiteRevision{
					{
						Path:     oplet.cypressNode,
						Revision: oplet.flushedStateRevision,
					},
				},
			},
		})

	if err != nil {
		if yterrors.ContainsErrorCode(err, yterrors.CodePrerequisiteCheckFailed) {
			oplet.l.Info("prerequisite check failed during flushing persistent state", log.Error(err))
			// If the state revision is outdated, we can not flush the state because we can accidentally
			// override changed cypress state. In that case we assume that cypress state is correct
			// and reload it on the next pass.
			oplet.pendingUpdateFromCypressNode = true
		} else {
			oplet.l.Error("error flushing operation", log.Error(err))
		}
		return err
	}

	oplet.l.Info("operation's persistent state flushed")

	oplet.flushedPersistentState = oplet.persistentState
	oplet.flushedInfoState = oplet.infoState

	// flushedStateRevision is outdated after flushing.
	// We can not do set and get_revision atomically now, so just reload the whole state from cypress.
	oplet.pendingUpdateFromCypressNode = true

	return nil
}

func (oplet *Oplet) Pass(ctx context.Context, checkOpLiveness bool) error {
	err := oplet.EnsureUpdatedFromCypress(ctx)

	// If something has changed, the error may go away,
	// so reset backoff and try to process op again.
	if oplet.needFlushPersistentState() {
		oplet.resetBackoff()
	}

	if oplet.Inappropriate() {
		return err
	}

	var flushErr error
	// Flush state before updating the ACL because both writes change the root revision.
	if err == nil && !reflect.DeepEqual(oplet.cypressACL, oplet.acl) {
		defer func() {
			if flushErr == nil {
				oplet.reconcileCypressACL(ctx)
			}
		}()
	}

	if oplet.Broken() || oplet.needsBackoff() {
		return err
	}

	if err == nil && checkOpLiveness {
		err = oplet.CheckOperationLiveness(ctx)
	}
	if err == nil {
		err = oplet.EnsureOperationInValidState(ctx)
	}

	if err == nil {
		oplet.clearError()
		oplet.resetBackoff()
	} else {
		oplet.increaseBackoff()
	}

	// We always try to flush the state, even if the error has occurred,
	// because we want to persist this error in cypress.
	flushErr = oplet.EnsurePersistentStateFlushed(ctx)

	if err != nil {
		if flushErr != nil {
			oplet.l.Debug("failed to flush error to cypress", log.Error(flushErr))
		}
		return err
	} else {
		return flushErr
	}
}

type YTOperationBriefInfo struct {
	ID         yt.OperationID    `yson:"id,omitempty" json:"id,omitempty"`
	URL        string            `yson:"url,omitempty" json:"url,omitempty"`
	State      yt.OperationState `yson:"state,omitempty" json:"state,omitempty"`
	Suspended  bool              `yson:"suspended" json:"suspended"`
	StartTime  *yson.Time        `yson:"start_time,omitempty" json:"start_time,omitempty"`
	FinishTime *yson.Time        `yson:"finish_time,omitempty" json:"finish_time,omitempty"`
}

type OpletBriefInfo struct {
	State                           OpletState           `yson:"state" json:"state"`
	Health                          OpletHealth          `yson:"health" json:"health"`
	HealthReason                    string               `yson:"health_reason" json:"health_reason"`
	SpecletDiff                     map[string]FieldDiff `yson:"speclet_diff,omitempty" json:"speclet_diff,omitempty"`
	YTOperation                     YTOperationBriefInfo `yson:"yt_operation,omitempty" json:"yt_operation,omitempty"`
	Creator                         string               `yson:"creator,omitempty" json:"creator,omitempty"`
	PoolTrees                       []string             `yson:"pool_trees,omitempty" json:"pool_trees,omitempty"`
	Pool                            string               `yson:"pool,omitempty" json:"pool,omitempty"`
	Stage                           string               `yson:"stage" json:"stage"`
	CreationTime                    *yson.Time           `yson:"creation_time,omitempty" json:"creation_time,omitempty"`
	StrawberryStateModificationTime *yson.Time           `yson:"strawberry_state_modification_time,omitempty" json:"strawberry_state_modification_time,omitempty"`
	SpecletModificationTime         *yson.Time           `yson:"speclet_modification_time,omitempty" json:"speclet_modification_time,omitempty"`
	IncarnationIndex                int                  `yson:"incarnation_index" json:"incarnation_index"`
	CtlAttributes                   map[string]any       `yson:"ctl_attributes" json:"ctl_attributes"`
	OpletInfo                       yson.RawValue        `yson:"oplet_info,omitempty" json:"oplet_info,omitempty"`
	Error                           string               `yson:"error,omitempty" json:"error,omitempty"`
}

// GetBriefInfo should work even if oplet is broken.
func (oplet *Oplet) GetBriefInfo() (briefInfo OpletBriefInfo) {
	briefInfo.State = oplet.State()
	briefInfo.Health, briefInfo.HealthReason = oplet.Health()
	briefInfo.Creator = oplet.persistentState.Creator
	briefInfo.Stage = oplet.strawberrySpeclet.StageOrDefault()
	briefInfo.CreationTime = getYSONTimePointerOrNil(oplet.strawberryStateCreationTime)
	briefInfo.StrawberryStateModificationTime = getYSONTimePointerOrNil(oplet.strawberryStateModificationTime)
	briefInfo.SpecletModificationTime = getYSONTimePointerOrNil(oplet.specletModificationTime)
	briefInfo.IncarnationIndex = oplet.persistentState.IncarnationIndex
	briefInfo.OpletInfo = oplet.persistentState.OpletInfo
	if oplet.strawberrySpeclet.Pool != nil {
		briefInfo.Pool = *oplet.strawberrySpeclet.Pool
	}
	briefInfo.PoolTrees = oplet.strawberrySpeclet.PoolTrees

	if oplet.persistentState.YTOpID != yt.NullOperationID {
		briefInfo.YTOperation.URL = operationStringURL(oplet.agentInfo.ClusterURL, oplet.persistentState.YTOpID)
		briefInfo.YTOperation.State = oplet.persistentState.YTOpState
		briefInfo.YTOperation.Suspended = oplet.persistentState.YTOpSuspended
		briefInfo.YTOperation.ID = oplet.persistentState.YTOpID
		briefInfo.YTOperation.StartTime = getYSONTimePointerOrNil(oplet.infoState.YTOpStartTime)
		briefInfo.YTOperation.FinishTime = getYSONTimePointerOrNil(oplet.infoState.YTOpFinishTime)

		if !oplet.Broken() && oplet.Active() {
			if !reflect.DeepEqual(oplet.ytOpControllerSpeclet, oplet.controllerSpeclet) {
				briefInfo.SpecletDiff = specletDiff(oplet.ytOpControllerSpeclet, oplet.controllerSpeclet)
			}
			if !reflect.DeepEqual(oplet.strawberrySpeclet.RestartRequiredOptions, oplet.ytOpStrawberrySpeclet.RestartRequiredOptions) {
				diff := specletDiff(oplet.ytOpStrawberrySpeclet.RestartRequiredOptions, oplet.strawberrySpeclet.RestartRequiredOptions)
				if briefInfo.SpecletDiff == nil {
					briefInfo.SpecletDiff = diff
				} else {
					for key, fieldDiff := range diff {
						briefInfo.SpecletDiff[key] = fieldDiff
					}
				}
			}
		}
	}

	if oplet.controllerSpeclet == nil {
		// NB: We should get a list of available options even if
		// an oplet is broken and there is no speclet.
		defaultSpeclet, _ := oplet.c.ParseSpeclet(yson.RawValue("{}"))
		briefInfo.CtlAttributes = oplet.c.GetOpBriefAttributes(defaultSpeclet, briefInfo.OpletInfo)
	} else {
		briefInfo.CtlAttributes = oplet.c.GetOpBriefAttributes(oplet.controllerSpeclet, briefInfo.OpletInfo)
	}

	if oplet.Broken() {
		briefInfo.Error = oplet.BrokenError().Error()
	} else if oplet.infoState.Error != nil {
		briefInfo.Error = *oplet.infoState.Error
	}

	return
}

type OpletInfoForScaler struct {
	Alias             string
	OperationID       yt.OperationID
	ControllerSpeclet any
}

type ControllerOpletState struct {
	Health       OpletHealth
	NeedsRestart bool
	Reason       string
}
