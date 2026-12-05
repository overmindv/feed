package repository

import (
	"errors"
	"strings"
	"testing"
)

func TestRebuildCleanupBoundsBeforeDatabase(t *testing.T) {
	t.Parallel()
	store := New(nil, false)
	for _, id := range []string{"", "../run", "x'; DELETE FROM feed_items;--", strings.Repeat("a", 65)} {
		if _, err := store.ProtectRebuildRun(t.Context(), id); !errors.Is(err, ErrRebuildCleanupBounds) {
			t.Error("invalid guard reached the database", err)
		}
		if _, err := store.InspectRebuildRun(t.Context(), id); !errors.Is(err, ErrRebuildCleanupBounds) {
			t.Error("invalid inspection reached the database", err)
		}
		if _, err := store.CleanupRebuildBatch(t.Context(), id, 1); !errors.Is(err, ErrRebuildCleanupBounds) {
			t.Error("invalid cleanup reached the database", err)
		}
	}
	for _, limit := range []int{0, MaxRebuildRunPage + 1} {
		if _, err := store.ListRebuildRuns(t.Context(), "", limit); !errors.Is(err, ErrRebuildCleanupBounds) {
			t.Error("invalid page reached the database", err)
		}
	}
	if _, err := store.ListRebuildRuns(t.Context(), "bad/id", 1); !errors.Is(err, ErrRebuildCleanupBounds) {
		t.Error("invalid page position reached the database", err)
	}
	for _, size := range []int{0, MaxRebuildBatch + 1} {
		if _, err := store.CleanupRebuildBatch(t.Context(), "fixture", size); !errors.Is(err, ErrRebuildCleanupBounds) {
			t.Error("invalid batch reached the database", err)
		}
	}
}

func TestRebuildCleanupSQLBindsRun(t *testing.T) {
	t.Parallel()
	id := "x'); DELETE FROM feed_items; --"
	for _, stage := range rebuildStageTables() {
		for _, statement := range []sqlStatement{stage.count(id), stage.deleteBatch(id, 7)} {
			query, args := statement.Sql()
			if strings.Contains(query, id) {
				t.Error("run identifier became SQL", stage.table.TableName())
			}
			bound := false
			for _, arg := range args {
				if text, ok := arg.(string); ok && text == id {
					bound = true
				}
			}
			if !bound {
				t.Error("run identifier was not a parameter", stage.table.TableName())
			}
		}
	}
}
