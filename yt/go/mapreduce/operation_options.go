package mapreduce

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/cenkalti/backoff/v4"

	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/mapreduce/spec"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

type OperationOption interface {
	isOperationOption()
}

type localFilesOption struct {
	paths []string
}

func (l *localFilesOption) isOperationOption() {}

type localFileReader struct {
	file     io.Reader
	consumed bool
}

func (r *localFileReader) Read(p []byte) (int, error) {
	n, err := r.file.Read(p)
	if n > 0 {
		r.consumed = true
	}
	if err != nil && err != io.EOF {
		return n, backoff.Permanent(err)
	}
	return n, err
}

func prepareLocalFileWrite(f *os.File) func() (func(io.Writer) error, error) {
	r := &localFileReader{file: f}
	write := func(w io.Writer) error {
		_, err := io.Copy(w, r)
		return err
	}
	return func() (func(io.Writer) error, error) {
		if r.consumed {
			if _, err := f.Seek(0, io.SeekStart); err != nil {
				return nil, backoff.Permanent(err)
			}
			r.consumed = false
		}
		return write, nil
	}
}

func (p *prepare) uploadLocalFile(ctx context.Context, path string) (spec.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return spec.File{}, err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return spec.File{}, err
	}

	return p.uploadLockedFile(ctx, func() ypath.Path {
		return ypath.Path("//tmp").Child(guid.New().String())
	}, prepareLocalFileWrite(f), spec.File{
		Executable: info.Mode()&0111 != 0,
		FileName:   filepath.Base(path),
	})
}

func (l *localFilesOption) uploadLocalFiles(ctx context.Context, p *prepare) error {
	for _, path := range l.paths {
		file, err := p.uploadLocalFile(ctx, path)
		if err != nil {
			return fmt.Errorf("upload local file %q: %w", path, err)
		}
		p.spec.VisitUserScripts(func(script *spec.UserScript) {
			script.FilePaths = append(script.FilePaths, file)
		})
	}
	return nil
}

// WithLocalFiles makes local files available in every job sandbox under their basenames.
// A file is marked executable if any of its execute permission bits are set.
func WithLocalFiles(paths []string) OperationOption {
	return &localFilesOption{paths: paths}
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
