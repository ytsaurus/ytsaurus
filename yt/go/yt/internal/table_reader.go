package internal

import (
	"io"
	"reflect"

	"golang.org/x/xerrors"

	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/skiff"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

func NewTableReader(
	r io.ReadCloser,
	outputFormat any,
	tableSchema *schema.Schema,
	rspParams *TableReaderRspParams,
) (yt.TableReader, error) {
	raw := rawTableReader{raw: r}
	if rspParams != nil {
		raw.rspParams = *rspParams
	}

	if outputFormat != nil {
		if skiffFormat, ok := outputFormat.(skiff.Format); ok {
			reader, err := newSkiffTableReader(raw, skiffFormat, tableSchema)
			if err != nil {
				_ = r.Close()
				return nil, err
			}
			return reader, nil
		}
		return nil, xerrors.Errorf("unexpected output format: %+v", outputFormat)
	}
	return &ysonTableReader{rawTableReader: raw, y: yson.NewReaderKind(r, yson.StreamListFragment)}, nil
}

type TableReaderRspParams struct {
	StartRowIndex       *int64 `yson:"start_row_index"`
	ApproximateRowCount *int64 `yson:"approximate_row_count"`
}

func ZeroInitialize(v any) {
	value := reflect.ValueOf(v)
	if value.Kind() != reflect.Ptr {
		return
	}

	value = value.Elem()
	value.Set(reflect.Zero(value.Type()))
}

type ysonTableReader struct {
	rawTableReader
	y       *yson.Reader
	value   []byte
	end     bool
	started bool
}

func (r *ysonTableReader) Scan(value any) error {
	if r.err != nil {
		return r.err
	}
	if !r.started {
		return xerrors.New("call to Scan() before calling Next()")
	}
	if r.end {
		return xerrors.New("call to Scan() after EOF")
	}

	ZeroInitialize(value)
	r.err = yson.Unmarshal(r.value, value)
	return r.err
}

func (r *ysonTableReader) Next() bool {
	r.started = true

	if r.err != nil {
		return false
	} else if r.end {
		return false
	}

	var ok bool
	ok, r.err = r.y.NextListItem()
	if !ok {
		r.end = true
		return false
	} else if r.err != nil {
		return false
	}

	r.value, r.err = r.y.NextRawValue()
	return r.err == nil
}

func (r *ysonTableReader) Err() error {
	return r.err
}

type skiffTableReader struct {
	rawTableReader
	skiffDecoder *skiff.Decoder
	end          bool
}

func newSkiffTableReader(raw rawTableReader, format skiff.Format, tableSchema *schema.Schema) (*skiffTableReader, error) {
	skiffDecoder, err := skiff.NewDecoder(raw.raw, format, skiff.WithDecoderTableSchemas(tableSchema))
	if err != nil {
		return nil, err
	}
	return &skiffTableReader{rawTableReader: raw, skiffDecoder: skiffDecoder}, nil
}

func (r *skiffTableReader) Scan(value any) error {
	if r.err != nil {
		return r.err
	}
	if r.end {
		return xerrors.New("call to Scan() after EOF")
	}

	ZeroInitialize(value)
	r.err = r.skiffDecoder.Scan(value)
	return r.err
}

func (r *skiffTableReader) Next() bool {
	if r.err != nil {
		return false
	} else if r.end {
		return false
	}

	r.end = !r.skiffDecoder.Next()
	r.err = r.skiffDecoder.Err()
	return !r.end
}

func (r *skiffTableReader) Err() error {
	if r.err == nil {
		r.err = r.skiffDecoder.Err()
	}
	return r.err
}

type rawTableReader struct {
	raw       io.ReadCloser
	rspParams TableReaderRspParams
	err       error
}

func (r *rawTableReader) StartRowIndex() (int64, bool) {
	if r.rspParams.StartRowIndex != nil {
		return *r.rspParams.StartRowIndex, true
	} else {
		return 0, false
	}
}

func (r *rawTableReader) ApproximateRowCount() (int64, bool) {
	if r.rspParams.ApproximateRowCount != nil {
		return *r.rspParams.ApproximateRowCount, true
	} else {
		return 0, false
	}
}

func (r *rawTableReader) Close() error {
	if r.raw != nil {
		err := r.raw.Close()
		if r.err == nil {
			r.err = err
		}
		r.raw = nil
	}

	return r.err
}
