package repository

import (
	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
)

var (
	taskRuns       = table.FeedRebuildTaskRuns.FromSchema("")
	taskChanges    = table.FeedRebuildTaskChanges.FromSchema("")
	catalogRuns    = table.FeedRebuildCatalogRuns.FromSchema("")
	catalogChanges = table.FeedRebuildCatalogChanges.FromSchema("")
	materialRuns   = table.FeedRebuildMaterialRuns.FromSchema("")
	materialReplay = table.FeedRebuildMaterialReplay.FromSchema("")
	materialRows   = table.FeedRebuildMaterialRows.FromSchema("")
	materialEvents = table.FeedRebuildMaterialEvents.FromSchema("")
)

// Jet не описывает типы колонок результата jsonb_to_recordset в FROM.
// definition — статические поля JSON страницы или порции событий.
func jsonRecordset(payload []byte, definition string) pg.SelectTable {
	rows := pg.Raw("* FROM jsonb_to_recordset(#payload::jsonb) AS input ("+definition+")", pg.RawArgs{"#payload": payload})

	return pg.SELECT(rows).AsTable("entry")
}
