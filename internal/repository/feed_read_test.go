package repository

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
)

type feedReadRows struct {
	pgx.Rows
	ids     []string
	next    int
	failure error
	scanErr error
	closed  bool
}

func (r *feedReadRows) Next() bool {
	if r.next == len(r.ids) {
		return false
	}
	r.next++

	return true
}

func (r *feedReadRows) Scan(dest ...any) error {
	if r.scanErr != nil {
		return r.scanErr
	}
	*dest[0].(*string) = r.ids[r.next-1]

	return nil
}

func (r *feedReadRows) Err() error { return r.failure }
func (r *feedReadRows) Close()     { r.closed = true }

func TestFeedReadErrorsDiscardPartialItems(t *testing.T) {
	t.Parallel()
	broken := errors.New("fixture stream failed")
	for _, failure := range []error{context.Canceled, context.DeadlineExceeded, broken} {
		for _, ids := range [][]string{nil, {"first"}} {
			t.Run(fmt.Sprint(failure, len(ids)), func(t *testing.T) {
				t.Parallel()
				rows := &feedReadRows{ids: ids, failure: fmt.Errorf("stream: %w", failure)}
				items, err := readFeedItems(rows)
				if !errors.Is(err, failure) || items != nil || !rows.closed {
					t.Fatal("read must preserve the error, discard partial items and close rows", len(items), err, rows.closed)
				}
			})
		}
	}
}

func TestFeedReadScanErrorClosesRows(t *testing.T) {
	t.Parallel()
	failure := errors.New("fixture scan failed")
	rows := &feedReadRows{ids: []string{"first"}, scanErr: failure}
	items, err := readFeedItems(rows)
	if !errors.Is(err, failure) || items != nil || !rows.closed {
		t.Fatal("scan failure must close rows without items", err)
	}
}

func TestFeedReadSuccessPreservesEmptyAndOrder(t *testing.T) {
	t.Parallel()
	for _, ids := range [][]string{nil, {"second", "first"}} {
		rows := &feedReadRows{ids: ids}
		items, err := readFeedItems(rows)
		if err != nil || items == nil || !rows.closed {
			t.Fatal("successful empty reading must remain non-nil", items, err)
		}
		got := make([]string, 0, len(items))
		for _, item := range items {
			got = append(got, item.ID)
		}
		if len(got) != len(ids) || len(ids) != 0 && !reflect.DeepEqual(got, ids) {
			t.Fatal("feed order changed", got, ids)
		}
	}
}
