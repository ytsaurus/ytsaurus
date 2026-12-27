package mapreduce

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/cenkalti/backoff/v4"

	"go.ytsaurus.tech/yt/go/mapreduce/spec"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

type OperationOption interface {
	isOperationOption()
}

type localFilesOption struct {
	paths   []string
	options LocalFileOptions
}

func (l *localFilesOption) isOperationOption() {}

type localFileReader struct {
	file io.Reader
}

func (r *localFileReader) Read(p []byte) (int, error) {
	n, err := r.file.Read(p)
	if err != nil && err != io.EOF {
		return n, backoff.Permanent(err)
	}
	return n, err
}

func (p *prepare) uploadLocalFile(ctx context.Context, path string, opts LocalFileOptions) (spec.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return spec.File{}, err
	}
	if !info.Mode().IsRegular() {
		return spec.File{}, fmt.Errorf("expected a regular file")
	}

	file := spec.File{
		FileName:            opts.PathInJob,
		Executable:          info.Mode()&0111 != 0,
		BypassArtifactCache: opts.BypassArtifactCache,
	}
	if file.FileName == "" {
		file.FileName = filepath.Base(path)
	}

	var f *os.File
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	open := func() (io.Reader, error) {
		if f == nil {
			var err error
			f, err = os.Open(path)
			if err != nil {
				return nil, err
			}
		}
		_, err := f.Seek(0, io.SeekStart)
		return f, err
	}

	checksum := opts.MD5CheckSum
	if checksum == "" {
		r, err := open()
		if err != nil {
			return spec.File{}, err
		}
		h := md5.New()
		if _, err := io.Copy(h, &contextFileReader{ctx: ctx, file: r, locks: &p.fileLocks}); err != nil {
			return spec.File{}, err
		}
		checksum = hex.EncodeToString(h.Sum(nil))
	} else {
		digest, err := hex.DecodeString(checksum)
		if err != nil || len(digest) != md5.Size {
			return spec.File{}, fmt.Errorf("invalid MD5 checksum %q", checksum)
		}
		checksum = hex.EncodeToString(digest)
	}

	return p.uploadCachedFile(ctx, nil, file, func(ctx context.Context) (ypath.Path, error) {
		return p.mr.cacheFile(ctx, checksum, open)
	})
}

type contextFileReader struct {
	ctx   context.Context
	file  io.Reader
	locks *operationFileLocks
}

func (r *contextFileReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if err := r.locks.checkFinished(); err != nil {
		return 0, err
	}
	return r.file.Read(b)
}

func (l *localFilesOption) uploadLocalFiles(ctx context.Context, p *prepare) error {
	for _, path := range l.paths {
		file, err := p.uploadLocalFile(ctx, path, l.options)
		if err != nil {
			return fmt.Errorf("upload local file %q: %w", path, err)
		}
		p.spec.VisitUserScripts(func(script *spec.UserScript) {
			script.FilePaths = append(script.FilePaths, file)
		})
	}
	return nil
}

// WithLocalFiles makes regular local files available in every job sandbox under their basenames.
// Any local execute bit sets the executable attribute. Otherwise the job inherits
// the executable attribute of the Cypress file.
//
// Keep local files unchanged until the call that starts the operation returns.
func WithLocalFiles(paths []string) OperationOption {
	return &localFilesOption{paths: paths}
}

// LocalFileOptions configures a single job attachment.
type LocalFileOptions struct {
	// PathInJob defaults to the basename of the local path.
	PathInJob string
	// MD5CheckSum is the hexadecimal MD5 of the file contents. A cache hit skips reading the file.
	MD5CheckSum string
	// BypassArtifactCache tells the execution node to bypass its local artifact cache.
	BypassArtifactCache bool
}

// WithLocalFile makes a regular local file available in every job sandbox with the given options.
// Keep the local file unchanged as described in [WithLocalFiles].
func WithLocalFile(path string, opts LocalFileOptions) OperationOption {
	return &localFilesOption{paths: []string{path}, options: opts}
}

type skipSelfUploadOption struct {
}

func (l *skipSelfUploadOption) isOperationOption() {}

func SkipSelfUpload() OperationOption {
	return &skipSelfUploadOption{}
}

type startOperationOptsOption struct {
	options *yt.StartOperationOptions
}

func (o *startOperationOptsOption) isOperationOption() {}

func WithStartOperationOptions(options *yt.StartOperationOptions) OperationOption {
	return &startOperationOptsOption{options: options}
}

type disableIndexControlAttributesOption struct{}

func (o *disableIndexControlAttributesOption) isOperationOption() {}

// disableIndexControlAttributes disables index system columns ($row_index, $range_index)
// in Skiff input format.
func disableIndexControlAttributes() OperationOption {
	return &disableIndexControlAttributesOption{}
}

type disableGetInputTablesSchemaOption struct{}

func (o *disableGetInputTablesSchemaOption) isOperationOption() {}

// disableGetInputTablesSchema disables automatic retrieval of input table schema.
func disableGetInputTablesSchema() OperationOption {
	return &disableGetInputTablesSchemaOption{}
}
