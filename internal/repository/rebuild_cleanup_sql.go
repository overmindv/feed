package repository

import pg "github.com/go-jet/jet/v2/postgres"

type rebuildStageTable struct {
	table   pg.Table
	run     pg.ColumnString
	columns pg.ColumnList
	keys    []pg.Expression
}

func stageCleanupTable(t pg.Table, run pg.ColumnString, columns pg.ColumnList, keys ...pg.Expression) rebuildStageTable {
	return rebuildStageTable{
		table:   t,
		run:     run,
		columns: columns,
		keys:    append([]pg.Expression{run}, keys...),
	}
}

func rebuildStageTables() []rebuildStageTable {
	// Сначала дочерние данные, затем checkpoints. Activation receipt сюда не входит.
	return []rebuildStageTable{
		stageCleanupTable(previewCatalogCards, previewCatalogCards.RunID, previewCatalogCards.AllColumns, previewCatalogCards.EventKey, previewCatalogCards.Kind),
		stageCleanupTable(previewCatalogStates, previewCatalogStates.RunID, previewCatalogStates.AllColumns, previewCatalogStates.ResourceKey),
		stageCleanupTable(previewMaterialStates, previewMaterialStates.RunID, previewMaterialStates.AllColumns, previewMaterialStates.MaterialID),
		stageCleanupTable(previewTaskCards, previewTaskCards.RunID, previewTaskCards.AllColumns, previewTaskCards.EventKey),
		stageCleanupTable(previewRuns, previewRuns.RunID, previewRuns.AllColumns),
		stageCleanupTable(materialEvents, materialEvents.RunID, materialEvents.AllColumns, materialEvents.Partition, materialEvents.KafkaOffset),
		stageCleanupTable(materialReplay, materialReplay.RunID, materialReplay.AllColumns),
		stageCleanupTable(materialRows, materialRows.RunID, materialRows.AllColumns, materialRows.MaterialID),
		stageCleanupTable(materialRuns, materialRuns.RunID, materialRuns.AllColumns),
		stageCleanupTable(taskChanges, taskChanges.RunID, taskChanges.AllColumns, taskChanges.Revision),
		stageCleanupTable(taskRuns, taskRuns.RunID, taskRuns.AllColumns),
		stageCleanupTable(catalogChanges, catalogChanges.RunID, catalogChanges.AllColumns, catalogChanges.Revision),
		stageCleanupTable(catalogRuns, catalogRuns.RunID, catalogRuns.AllColumns),
	}
}

func (t rebuildStageTable) count(id string) pg.SelectStatement {
	values := make([]pg.Expression, len(t.columns))
	for i, column := range t.columns {
		values[i] = column
	}
	size := pg.IntExp(pg.Func("pg_column_size", pg.ROW(values...)))
	bytes := pg.COALESCE(pg.SUM(size), pg.Int64(0))

	return t.table.SELECT(pg.COUNT(pg.STAR), bytes).WHERE(t.run.EQ(pg.Text(id)))
}

func (t rebuildStageTable) deleteBatch(id string, limit int) pg.Statement {
	condition := t.run.EQ(pg.Text(id))
	if len(t.keys) == 1 {
		// Единственная строка checkpoint ограничена PRIMARY KEY (run_id).
		return t.table.DELETE().WHERE(condition)
	}
	order := make([]pg.OrderByClause, len(t.keys))
	for i, key := range t.keys {
		order[i] = key.ASC()
	}
	// ctid используется только внутри одного statement, после row lock выбранной пачки.
	// Это исключает дорогой повторный поиск PK при неточной статистике нового run.
	tid := pg.RawString("ctid")
	selectedID := pg.StringColumn("cleanup_tid")
	selected := pg.CTE("cleanup_batch", selectedID).AS(t.table.SELECT(tid).WHERE(condition).
		ORDER_BY(order...).LIMIT(int64(limit)).FOR(pg.UPDATE()))

	return pg.WITH(selected)(t.table.DELETE().USING(selected).WHERE(tid.EQ(selectedID)))
}
