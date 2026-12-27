package mapreduce

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/tink-crypto/tink-go/v2/keyset"
	"golang.org/x/xerrors"

	"go.ytsaurus.tech/library/go/core/buildinfo"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/internal/retry"
	"go.ytsaurus.tech/yt/go/mapreduce/spec"
	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/skiff"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

const uploadedFilesRemoveTimeout = time.Minute

type prepareAction func(ctx context.Context, p *prepare) error

// prepare holds state for all actions required to start operation.
type prepare struct {
	mr  *client
	ctx context.Context

	mapperState   *jobState
	reducerState  *jobState
	combinerState *jobState
	tasksState    map[string]*jobState

	spec    *spec.Spec
	actions []prepareAction

	uploadedFiles []ypath.Path
	fileLocks     operationFileLocks
}

func isRetriableUploadError(err error) bool {
	return retry.IsProxyBannedError(err) ||
		retry.IsRetriableError(err) ||
		xerrors.Is(err, io.ErrUnexpectedEOF)
}

func classifyCacheUploadError(err error, afterCreate bool) error {
	var permanent *backoff.PermanentError
	if err == nil || xerrors.As(err, &permanent) {
		return err
	}
	if !yterrors.ContainsErrorCode(err, yterrors.CodeAuthorizationError) &&
		!yterrors.ContainsErrorCode(err, yterrors.CodeNoSuchTransaction) &&
		(isRetriableUploadError(err) || yterrors.ContainsErrorCode(err, yterrors.CodeConcurrentTransactionLockConflict) ||
			(afterCreate && yterrors.ContainsResolveError(err))) {
		return err
	}
	return backoff.Permanent(err)
}

func (p *prepare) uploadSelf(ctx context.Context) (spec.File, error) {
	file := spec.File{FileName: "go-binary", Executable: true}
	return p.uploadCachedFile(ctx, p.mr.config.UploadSelfBackoff, file, p.mr.uploadSelf)
}

func (p *prepare) uploadCachedFile(
	ctx context.Context,
	b backoff.BackOff,
	file spec.File,
	upload func(context.Context) (ypath.Path, error),
) (spec.File, error) {
	var lockedFile spec.File
	err := p.fileLocks.retry(ctx, b, func() error {
		if err := p.fileLocks.begin(ctx); err != nil {
			return err
		}
		uploadCtx, cancel := p.fileLocks.contextUntilFinished(ctx)
		defer cancel()

		var err error
		if file.CypressPath == "" {
			file.CypressPath, err = upload(uploadCtx)
			if err != nil {
				return err
			}
		}
		lockedFile, err = p.fileLocks.lock(uploadCtx, file)
		if yterrors.ContainsResolveError(err) {
			// A missing file needs a fresh lookup. Other retries can reuse the upload.
			file.CypressPath = ""
		}
		return err
	})
	return lockedFile, err
}

func (p *prepare) uploadJobBinary(userScript *spec.UserScript) prepareAction {
	return func(ctx context.Context, p *prepare) error {
		binary := userScript.JobBinary
		var file spec.File
		switch {
		case binary.LocalPath != "" && binary.CypressPath == "" && binary.TransactionID == nil:
			var err error
			file, err = p.uploadLocalFile(ctx, binary.LocalPath, LocalFileOptions{MD5CheckSum: binary.MD5CheckSum})
			if err != nil {
				return xerrors.Errorf("mr: upload job binary %q: %w", binary.LocalPath, err)
			}
		case binary.CypressPath != "" && binary.LocalPath == "" && binary.MD5CheckSum == "":
			file = spec.File{CypressPath: binary.CypressPath, TransactionID: binary.TransactionID}
		default:
			return xerrors.New("mr: job binary must be a local path with an optional MD5 or a Cypress path with an optional transaction")
		}
		file.FileName = "go-binary"
		file.Executable = true
		userScript.FilePaths = append(userScript.FilePaths, file)
		return nil
	}
}

func (p *prepare) uploadJobState(userScript *spec.UserScript, state *jobState) prepareAction {
	return func(ctx context.Context, p *prepare) error {
		jobStateDir := p.mr.config.JobStateDirPath
		if jobStateDir == "" {
			jobStateDir = defaultJobStateDir
		}
		file, err := p.uploadLockedFile(ctx, func() ypath.Path {
			id := guid.New().String()
			return jobStateDir.Child(id[:2]).Child(id)
		}, func() (func(io.Writer) error, error) {
			b, err := encodeJob(state)
			if err != nil {
				return nil, backoff.Permanent(err)
			}

			ct, err := p.mr.aead.Encrypt(b.Bytes(), nil)
			if err != nil {
				return nil, backoff.Permanent(err)
			}
			return func(w io.Writer) error {
				_, err := w.Write(ct)
				return err
			}, nil
		}, spec.File{FileName: "job-state"})
		if err != nil {
			return err
		}
		userScript.FilePaths = append(userScript.FilePaths, file)
		return nil
	}
}

func (p *prepare) uploadLockedFile(
	ctx context.Context,
	newPath func() ypath.Path,
	prepareWrite func() (func(io.Writer) error, error),
	file spec.File,
) (lockedFile spec.File, err error) {
	var failedUploads []ypath.Path
	err = p.fileLocks.retry(ctx, nil, func() (err error) {
		if err := p.fileLocks.begin(ctx); err != nil {
			return err
		}

		uploadCtx, cancel := p.fileLocks.contextUntilFinished(ctx)
		defer cancel()

		fileCreated := false
		defer func() {
			var permanent *backoff.PermanentError
			if err != nil && !xerrors.As(err, &permanent) &&
				!isRetriableUploadError(err) &&
				(!fileCreated || !yterrors.ContainsResolveError(err)) {
				err = backoff.Permanent(err)
			}
		}()

		write, err := prepareWrite()
		if err != nil {
			return err
		}
		tmpPath := newPath()
		_, err = p.mr.yc.CreateNode(uploadCtx, tmpPath, yt.NodeFile, &yt.CreateNodeOptions{Recursive: true})
		// A failed create may have succeeded without returning its response.
		p.uploadedFiles = append(p.uploadedFiles, tmpPath)
		defer func() {
			if err != nil {
				failedUploads = append(failedUploads, tmpPath)
			}
		}()
		if err != nil {
			return err
		}
		fileCreated = true

		w, err := p.mr.yc.WriteFile(uploadCtx, tmpPath, nil)
		if err != nil {
			return err
		}
		if err = write(w); err != nil {
			_ = w.Close()
			return err
		}
		if err = w.Close(); err != nil {
			return err
		}

		file.CypressPath = tmpPath
		lockedFile, err = p.fileLocks.lock(uploadCtx, file)
		return err
	})
	if err == nil && len(failedUploads) > 0 {
		cleanupCtx, cancel := context.WithTimeout(ctx, uploadedFilesRemoveTimeout)
		cleanupCtx, cancelOnFinished := p.fileLocks.contextUntilFinished(cleanupCtx)
		for _, path := range failedUploads {
			_ = p.mr.yc.RemoveNode(cleanupCtx, path, &yt.RemoveNodeOptions{Force: true})
		}
		cancelOnFinished()
		cancel()
	}
	return lockedFile, err
}

func (p *prepare) addJobCommand(
	job any,
	userScript **spec.UserScript,
	state *jobState,
	outputTableCount int,
	opts []OperationOption,
) error {
	if *userScript == nil {
		*userScript = &spec.UserScript{}
	}
	(*userScript).Command = jobCommand(job, outputTableCount)
	p.setGoMaxProc(*userScript)
	if err := p.setupInputOutputFormat(job, userScript, state, opts); err != nil {
		return err
	}

	state.Job = job
	p.actions = append(p.actions, p.uploadJobState(*userScript, state))
	return nil
}

func (p *prepare) setupInputOutputFormat(job any, userScript **spec.UserScript, state *jobState, opts []OperationOption) error {
	typedJob, ok := job.(Job)
	if !ok {
		return nil
	}

	if containsSkiffSchemas(typedJob.InputTypes()) {
		if err := p.setupSkiffInputFormat(typedJob, userScript, state, opts); err != nil {
			return xerrors.Errorf("failed to setup skiff input format: %w", err)
		}
	}

	if containsSkiffSchemas(typedJob.OutputTypes()) {
		if err := setupSkiffOutputFormat(typedJob, userScript, state); err != nil {
			return xerrors.Errorf("failed to setup skiff output format: %w", err)
		}
	}

	return nil
}

func (p *prepare) setupSkiffInputFormat(job Job, userScript **spec.UserScript, state *jobState, opts []OperationOption) error {
	enableIndexControlAttributes := true
	shouldGetInputTablesSchema := true
	for _, opt := range opts {
		switch opt.(type) {
		case *disableIndexControlAttributesOption:
			enableIndexControlAttributes = false
		case *disableGetInputTablesSchemaOption:
			shouldGetInputTablesSchema = false
		}
	}

	systemColumns := []skiff.Schema{{Type: skiff.TypeBoolean, Name: "$key_switch"}}
	if enableIndexControlAttributes {
		systemColumns = append(systemColumns,
			skiff.Schema{Type: skiff.TypeVariant8, Name: "$row_index", Children: []skiff.Schema{{Type: skiff.TypeNothing}, {Type: skiff.TypeInt64}}},
			skiff.Schema{Type: skiff.TypeVariant8, Name: "$range_index", Children: []skiff.Schema{{Type: skiff.TypeNothing}, {Type: skiff.TypeInt64}}},
		)
	}
	inputTypes := job.InputTypes()
	skiffSchemas := make([]skiff.Schema, len(inputTypes))
	for i, inputType := range inputTypes {
		skiffSchema, ok := inputType.(skiff.Schema)
		if !ok {
			return fmt.Errorf("all input types must be *skiff.Schema or none of them, got %T", inputType)
		}
		skiffSchemas[i] = skiff.Schema{
			Type:     skiffSchema.Type,
			Name:     skiffSchema.Name,
			Children: append(systemColumns, skiffSchema.Children...),
		}
	}

	var tableSchemas []*schema.Schema
	if shouldGetInputTablesSchema {
		var err error
		tableSchemas, err = p.getInputTableSchemas()
		if err != nil {
			return err
		}
		if len(tableSchemas) != len(skiffSchemas) {
			return fmt.Errorf("number of tables (%d) does not match number of skiff schemas (%d)", len(tableSchemas), len(skiffSchemas))
		}
	}

	state.InputTablesInfo = make([]TableInfo, len(skiffSchemas))
	for i, schema := range skiffSchemas {
		info := TableInfo{SkiffSchema: &schema}
		if shouldGetInputTablesSchema && i < len(tableSchemas) {
			info.TableSchema = tableSchemas[i]
		}
		state.InputTablesInfo[i] = info
	}

	(*userScript).InputFormat = createSkiffFormat(skiffSchemas)
	return nil
}

func setupSkiffOutputFormat(job Job, userScript **spec.UserScript, state *jobState) error {
	outputTypes := job.OutputTypes()
	outputSchemas := make([]skiff.Schema, len(outputTypes))
	for i, outputType := range outputTypes {
		skiffSchema, ok := outputType.(skiff.Schema)
		if !ok {
			return fmt.Errorf("all input types must be *skiff.Schema or none of them, got %T", outputType)
		}
		outputSchemas[i] = skiffSchema
	}

	state.OutputTablesInfo = make([]TableInfo, len(outputSchemas))
	for i, schema := range outputSchemas {
		state.OutputTablesInfo[i] = TableInfo{SkiffSchema: &schema}
	}

	(*userScript).OutputFormat = createSkiffFormat(outputSchemas)
	return nil
}

func containsSkiffSchemas(types []any) bool {
	for _, t := range types {
		if _, ok := t.(skiff.Schema); ok {
			return true
		}
	}
	return false
}

func createSkiffFormat(schemas []skiff.Schema) skiff.Format {
	tableSchemas := make([]any, len(schemas))
	for i, schema := range schemas {
		tableSchemas[i] = &schema
	}
	return skiff.Format{
		Name:         "skiff",
		TableSchemas: tableSchemas,
	}
}

func isClusterQualifiedPath(path ypath.YPath) bool {
	switch path := path.(type) {
	case ypath.Rich:
		return path.Cluster != ""
	case *ypath.Rich:
		return path.Cluster != ""
	case ypath.Path:
		rich, err := ypath.Parse(path.String())
		return err == nil && rich.Cluster != ""
	case *ypath.Path:
		rich, err := ypath.Parse(path.String())
		return err == nil && rich.Cluster != ""
	default:
		return false
	}
}

func (p *prepare) getInputTableSchemas() ([]*schema.Schema, error) {
	var yc yt.CypressClient = p.mr.yc
	if p.mr.tx != nil {
		yc = p.mr.tx
	}

	schemas := make([]*schema.Schema, len(p.spec.InputTablePaths))
	for i, inputTablePath := range p.spec.InputTablePaths {
		if isClusterQualifiedPath(inputTablePath) {
			continue
		}

		var attrs struct {
			Schema     schema.Schema `yson:"schema"`
			SchemaMode string        `yson:"schema_mode"`
		}

		err := yc.GetNode(p.ctx, inputTablePath.YPath().Attrs(), &attrs, &yt.GetNodeOptions{
			Attributes: []string{"schema", "schema_mode"},
		})
		if err != nil {
			return nil, xerrors.Errorf("failed to get schema for table %v: %w", inputTablePath.YPath(), err)
		}

		if attrs.SchemaMode == "weak" {
			schemas[i] = nil
		} else {
			schemas[i] = &attrs.Schema
		}
	}

	return schemas, nil
}

func (p *prepare) setGoMaxProc(spec *spec.UserScript) {
	if spec == nil {
		return
	}
	maxProc := 1
	if spec.CPULimit > 0 {
		maxProc = int(math.Ceil(float64(spec.CPULimit)))
	}
	if spec.Environment == nil {
		spec.Environment = make(map[string]string)
	}
	if _, ok := spec.Environment[GoMaxProcEnvName]; !ok {
		spec.Environment[GoMaxProcEnvName] = strconv.Itoa(maxProc)
	}
}

func isSelfUploadOperationType(operationType yt.OperationType) bool {
	switch operationType {
	case yt.OperationRemoteCopy, yt.OperationMerge, yt.OperationSort, yt.OperationErase:
		return false
	}
	return true
}

func (p *prepare) prepare(opts []OperationOption) error {
	skipSelfUpload := !isSelfUploadOperationType(p.spec.Type)
	for _, opt := range opts {
		switch opt := opt.(type) {
		case *localFilesOption:
			p.actions = append(p.actions, opt.uploadLocalFiles)
		case *skipSelfUploadOption:
			skipSelfUpload = true
		case *startOperationOptsOption:
			// This option is handled in start.
		case *disableIndexControlAttributesOption:
			// This option is handled in addJobCommand.
		default:
			panic(fmt.Sprintf("unsupported option type %T", opt))
		}
	}

	var selfUploadScripts []*spec.UserScript
	p.spec.VisitUserScripts(func(us *spec.UserScript) {
		if us.JobBinary != nil {
			p.actions = append(p.actions, p.uploadJobBinary(us))
		} else if !skipSelfUpload {
			selfUploadScripts = append(selfUploadScripts, us)
		}
	})
	if len(selfUploadScripts) > 0 {
		file, err := p.uploadSelf(p.ctx)
		if err != nil {
			return err
		}
		for _, us := range selfUploadScripts {
			us.FilePaths = append(us.FilePaths, file)
		}
	}

	if p.spec.SecureVault == nil {
		p.spec.SecureVault = map[string]any{}
	}

	var jobStateKey bytes.Buffer
	if err := p.mr.jobStateKey.Write(keyset.NewJSONWriter(&jobStateKey), &plaintextAEAD{}); err != nil {
		return err
	}
	p.spec.SecureVault["job_state_key"] = jobStateKey.String()

	if len(p.spec.ACL) == 0 || len(p.mr.defaultACL) != 0 {
		p.spec.ACL = p.mr.defaultACL
	}

	if err := setStartedBy(p.spec); err != nil {
		return err
	}

	var cypress yt.CypressClient = p.mr.yc
	if p.mr.tx != nil {
		cypress = p.mr.tx
	}

	if p.spec.Type != yt.OperationRemoteCopy {
		for _, inputTablePath := range p.spec.InputTablePaths {
			if isClusterQualifiedPath(inputTablePath) {
				continue
			}

			var tableAttrs struct {
				Typ    yt.NodeType   `yson:"type"`
				Schema schema.Schema `yson:"schema"`
			}

			err := cypress.GetNode(p.ctx, inputTablePath.YPath().Attrs(), &tableAttrs, nil)
			if yterrors.ContainsResolveError(err) {
				return xerrors.Errorf("mr: input table %v is missing: %w", inputTablePath.YPath(), err)
			} else if err != nil {
				return err
			}

			if tableAttrs.Typ != yt.NodeTable {
				return xerrors.Errorf("mr: input %q is not a table: type=%v", inputTablePath.YPath(), tableAttrs.Typ)
			}
		}
	}

	createOutputTable := func(path ypath.YPath) error {
		if ok, err := cypress.NodeExists(p.ctx, path, nil); err != nil {
			return err
		} else if !ok {
			_, err := cypress.CreateNode(p.ctx, path, yt.NodeTable, nil)
			if err != nil {
				return err
			}
		}

		return nil
	}

	for _, outputTablePath := range p.spec.OutputTablePaths {
		if err := createOutputTable(outputTablePath); err != nil {
			return err
		}
	}

	for _, us := range p.spec.Tasks {
		for _, outputTablePath := range us.OutputTablePaths {
			if err := createOutputTable(outputTablePath); err != nil {
				return err
			}
		}
	}

	for _, action := range p.actions {
		err := action(p.ctx, p)
		if err != nil {
			return err
		}
	}

	return nil
}

func (p *prepare) removeUploadedFiles() {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(p.ctx), uploadedFilesRemoveTimeout)
	defer cancel()

	for _, path := range p.uploadedFiles {
		_ = p.mr.yc.RemoveNode(ctx, path, &yt.RemoveNodeOptions{Force: true})
	}
}

func (p *prepare) start(opts []OperationOption) (op *operation, err error) {
	defer func() {
		if err != nil {
			p.fileLocks.abort()
			p.removeUploadedFiles()
		}
	}()

	if err = p.prepare(opts); err != nil {
		return nil, err
	}

	var startOperationOptions *yt.StartOperationOptions
	for _, opt := range opts {
		startOperationOptsOption, ok := opt.(*startOperationOptsOption)
		if ok {
			startOperationOptions = startOperationOptsOption.options
			break
		}
	}

	id, err := p.startOperation(startOperationOptions)
	if err != nil {
		return nil, err
	}

	p.fileLocks.releaseAfterStart(p.ctx, *id)

	return &operation{yc: p.mr.yc, ctx: p.ctx, opID: *id}, nil
}

func (p *prepare) startOperation(opts *yt.StartOperationOptions) (*yt.OperationID, error) {
	expBackoff := backoff.WithContext(backoff.NewExponentialBackOff(), p.ctx)
	for {
		id, err := p.mr.operationStartClient().StartOperation(p.ctx, p.spec.Type, p.spec, opts)
		if err == nil {
			return &id, nil
		}
		if !(p.mr.config.ShouldRetryTooManyOperationsError && yterrors.ContainsErrorCode(err, yterrors.CodeTooManyOperations)) {
			return nil, err
		}

		b := expBackoff.NextBackOff()
		if b == backoff.Stop {
			return nil, err
		}

		select {
		case <-time.After(b):
		case <-p.ctx.Done():
			return nil, p.ctx.Err()
		}
	}
}

func setStartedBy(spec *spec.Spec) error {
	u, err := user.Current()
	if err != nil {
		return err
	}
	hostname, err := os.Hostname()
	if err != nil {
		return err
	}
	execPath, err := os.Executable()
	if err != nil {
		return err
	}

	spec.StartedBy = map[string]any{
		"binary":          execPath,
		"binary_name":     filepath.Base(execPath),
		"hostname":        hostname,
		"pid":             os.Getpid(),
		"user":            u.Username,
		"wrapper_version": fmt.Sprintf("yt/go/mapreduce@%s", buildinfo.Info.ArcadiaSourceRevision),
	}
	return nil
}
