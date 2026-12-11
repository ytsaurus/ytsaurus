package smartreader

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/go/internal/retry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type tableStream struct {
	openErr error
	rows    int
	err     error
}

type scriptedTx struct {
	yt.Tx
	streams []tableStream
	opens   int
	pauses  []time.Duration
}

func (tx *scriptedTx) ReadTable(context.Context, ypath.YPath, *yt.ReadTableOptions) (yt.TableReader, error) {
	stream := tx.streams[tx.opens]
	tx.opens++
	if stream.openErr != nil {
		return nil, stream.openErr
	}
	return &scriptedTableReader{rows: stream.rows, err: stream.err}, nil
}

func (tx *scriptedTx) Finished() <-chan struct{} {
	return nil
}

func (tx *scriptedTx) after(d time.Duration) <-chan time.Time {
	tx.pauses = append(tx.pauses, d)
	fired := make(chan time.Time, 1)
	fired <- time.Time{}
	return fired
}

type scriptedTableReader struct {
	rows int
	err  error
}

func (r *scriptedTableReader) Next() bool {
	if r.rows == 0 {
		return false
	}
	r.rows--
	return true
}

func (r *scriptedTableReader) Scan(any) error {
	return nil
}

func (r *scriptedTableReader) Err() error {
	return r.err
}

func (r *scriptedTableReader) Close() error {
	return nil
}

func (r *scriptedTableReader) StartRowIndex() (int64, bool) {
	return 0, true
}

func newScriptedReader(tx *scriptedTx) *smartReader {
	return &smartReader{
		ctx:     context.Background(),
		tx:      tx,
		l:       &nop.Logger{},
		options: &yt.ReadTableOptions{},
		after:   tx.after,
		ranges:  []ypath.Range{{}},
	}
}

func TestSmartReaderStopsAfterAttemptLimit(t *testing.T) {
	openErr := yterrors.Err(yterrors.CodeUnavailable)
	tx := &scriptedTx{streams: slices.Repeat([]tableStream{{openErr: openErr}}, attemptLimit)}
	r := newScriptedReader(tx)

	require.False(t, r.Next())
	require.ErrorIs(t, r.Err(), openErr)
	require.Equal(t, attemptLimit, tx.opens)
	require.Equal(t, slices.Repeat([]time.Duration{*retry.TryGetReadBackoffDuration(openErr)}, attemptLimit-1), tx.pauses)
}

func TestSmartReaderFailsAtOnceOnPermanentError(t *testing.T) {
	openErr := yterrors.Err(yterrors.CodeAuthorizationError)
	tx := &scriptedTx{streams: []tableStream{{openErr: openErr}}}
	r := newScriptedReader(tx)

	require.False(t, r.Next())
	require.ErrorIs(t, r.Err(), openErr)
	require.Equal(t, 1, tx.opens)
	require.Empty(t, tx.pauses)
}

func TestSmartReaderReopensAtOnceAfterReadingRow(t *testing.T) {
	brokenStream := tableStream{rows: 1, err: errors.New("stream broken")}
	streams := append(slices.Repeat([]tableStream{brokenStream}, attemptLimit+1), tableStream{rows: 1})
	tx := &scriptedTx{streams: streams}
	r := newScriptedReader(tx)

	rows := 0
	for r.Next() {
		rows++
	}
	require.NoError(t, r.Err())
	require.Equal(t, len(streams), rows)
	require.Empty(t, tx.pauses)
}

func TestSmartReaderReportsStreamErrorWhenReopenFails(t *testing.T) {
	streamErr := errors.New("stream broken")
	tx := &scriptedTx{streams: []tableStream{
		{rows: 1, err: streamErr},
		{openErr: yterrors.Err(yterrors.CodeResolveError)},
	}}
	r := newScriptedReader(tx)

	require.True(t, r.Next())
	require.False(t, r.Next())
	require.ErrorIs(t, r.Err(), streamErr)
}
