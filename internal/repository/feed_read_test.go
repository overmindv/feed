package repository

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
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
	columns int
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
	r.columns = len(dest)
	*dest[0].(*string) = r.ids[r.next-1]

	return nil
}

func TestOffsetQueryOmitsRawPayload(t *testing.T) {
	t.Parallel()
	for _, material := range []bool{false, true} {
		t.Run(fmt.Sprint(material), func(t *testing.T) {
			t.Parallel()
			query, _ := feedItemsQuery(material, 50, 0).Sql()
			if strings.Contains(query, "raw_payload") {
				t.Error("card query selects raw_payload")
			}
		})
	}
}

func TestFeedReadCardColumns(t *testing.T) {
	t.Parallel()
	rows := &feedReadRows{ids: []string{"card"}}
	items, err := readFeedItems(rows)
	if err != nil || len(items) != 1 || rows.columns != 11 || !rows.closed {
		t.Fatal("card scan must read eleven metadata columns and close rows", rows.columns, err)
	}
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
				rows := &feedReadRows{
					ids:     ids,
					failure: fmt.Errorf("stream: %w", failure),
				}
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
	rows := &feedReadRows{
		ids:     []string{"first"},
		scanErr: failure,
	}
	items, err := readFeedItems(rows)
	if !errors.Is(err, failure) || items != nil || !rows.closed {
		t.Fatal("scan failure must close rows without items", err)
	}
}

func TestFeedReadSuccessPreservesEmptyAndOrder(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		ids  []string
	}{
		{name: "empty result"},
		{name: "keeps row order", ids: []string{"second", "first"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rows := &feedReadRows{
				ids: tt.ids,
			}
			items, err := readFeedItems(rows)
			if err != nil || items == nil || !rows.closed {
				t.Fatal("successful read must return non-nil items and close rows", items, err)
			}
			got := make([]string, 0, len(items))
			for _, item := range items {
				got = append(got, item.ID)
			}
			if len(got) != len(tt.ids) || len(tt.ids) != 0 && !reflect.DeepEqual(got, tt.ids) {
				t.Fatal("feed order changed", got, tt.ids)
			}
		})
	}
}
