package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
	"github.com/overmindv/feed/internal/rebuild"
)

const (
	RebuildRunOpen     = "open"
	RebuildRunCleaning = "cleaning"
	RebuildRunCleaned  = "cleaned"
	MaxRebuildRunPage  = 100
	MaxRebuildBatch    = 10000
)

var (
	ErrRebuildRunClosed     = errors.New("rebuild run is being cleaned or was cleaned; use a new run ID")
	ErrRebuildRunBusy       = errors.New("rebuild run has an active operation; retry after it finishes")
	ErrRebuildRunNotFound   = errors.New("rebuild run was not found")
	ErrRebuildRunActivated  = errors.New("activated rebuild runs and their receipts cannot be cleaned")
	ErrRebuildCleanupBounds = errors.New("invalid rebuild run or cleanup bounds")

	rebuildRuns = table.FeedRebuildRuns.FromSchema("")
)

type RebuildRunInfo struct {
	RunID                 string     `json:"run_id"`
	State                 string     `json:"state"`
	RegisteredAt          time.Time  `json:"registered_at"`
	CleanupStartedAt      *time.Time `json:"cleanup_started_at,omitempty"`
	CleanedAt             *time.Time `json:"cleaned_at,omitempty"`
	ProtectedByActivation bool       `json:"protected_by_activation"`
}

type RebuildRunPage struct {
	Items     []RebuildRunInfo `json:"items"`
	NextAfter string           `json:"next_after"`
}

type RebuildTableCount struct {
	Table    string `json:"table"`
	Rows     int64  `json:"rows"`
	RowBytes int64  `json:"estimated_row_bytes"`
}

type RebuildRunInspection struct {
	Run      RebuildRunInfo      `json:"run"`
	Tables   []RebuildTableCount `json:"tables"`
	Rows     int64               `json:"rows"`
	RowBytes int64               `json:"estimated_row_bytes"`
}

type RebuildCleanupBatch struct {
	RunID       string `json:"run_id"`
	State       string `json:"state"`
	Table       string `json:"table,omitempty"`
	DeletedRows int64  `json:"deleted_rows"`
	Complete    bool   `json:"complete"`
}

type RebuildLease struct {
	conn *pgx.Conn
	tx   pgx.Tx
}

func (l *RebuildLease) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = l.tx.Rollback(ctx)
	_ = l.conn.Close(ctx)
}

func rebuildRunLockKey(id string) pg.IntegerExpression {
	// regclass находит ту же таблицу по search_path, даже если первая схема пустая.
	registry := pg.RawString("'feed_rebuild_runs'::regclass::oid::text")
	name := pg.Text("feed.rebuild.v1:").CONCAT(registry).CONCAT(pg.Text(":")).CONCAT(pg.Text(id))

	return pg.IntExp(pg.Func("hashtextextended", name, pg.Int64(0)))
}

func (r *Postgres) ProtectRebuildRun(ctx context.Context, id string) (*RebuildLease, error) {
	if !rebuild.ValidRunID(id) {
		return nil, ErrRebuildCleanupBounds
	}
	// Отдельная транзакция не занимает слот пула во время сетевых запросов prepare.
	conn, err := pgx.ConnectConfig(ctx, r.pool.Config().ConnConfig.Copy())
	if err != nil {
		return nil, fmt.Errorf("open rebuild operation guard: %w", err)
	}
	closeConn := func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}
	registry := rebuildRuns
	// Регистрация коммитится до lease: страницы пишутся через другое соединение.
	if _, err = exec(ctx, conn, registry.INSERT(registry.RunID).VALUES(id).ON_CONFLICT(registry.RunID).DO_NOTHING()); err != nil {
		closeConn()

		return nil, fmt.Errorf("register rebuild operation: %w", err)
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{
		IsoLevel: pgx.ReadCommitted,
	})
	if err != nil {
		closeConn()

		return nil, err
	}
	lease := &RebuildLease{
		conn: conn,
		tx:   tx,
	}
	var locked bool
	if err = queryRow(ctx, tx, pg.SELECT(pg.Func("pg_try_advisory_xact_lock_shared", rebuildRunLockKey(id)))).Scan(&locked); err != nil {
		lease.Close()

		return nil, err
	}
	if !locked {
		lease.Close()

		return nil, ErrRebuildRunBusy
	}
	var state string
	if err = queryRow(ctx, tx, registry.SELECT(registry.State).WHERE(registry.RunID.EQ(pg.Text(id)))).Scan(&state); err != nil {
		lease.Close()

		return nil, err
	}
	if state != RebuildRunOpen {
		lease.Close()

		return nil, ErrRebuildRunClosed
	}

	return lease, nil
}

func rebuildRunQuery() pg.SelectStatement {
	r, a := rebuildRuns, activationRuns
	protected := pg.EXISTS(a.SELECT(a.RunID).WHERE(a.RunID.EQ(r.RunID)))

	return r.SELECT(r.RunID, r.State, r.RegisteredAt, r.CleanupStartedAt, r.CleanedAt, protected)
}

func scanRebuildRun(row pgx.Row) (RebuildRunInfo, error) {
	var run RebuildRunInfo
	err := row.Scan(&run.RunID, &run.State, &run.RegisteredAt, &run.CleanupStartedAt, &run.CleanedAt, &run.ProtectedByActivation)

	return run, err
}

func (r *Postgres) ListRebuildRuns(ctx context.Context, after string, limit int) (RebuildRunPage, error) {
	if limit < 1 || limit > MaxRebuildRunPage || (after != "" && !rebuild.ValidRunID(after)) {
		return RebuildRunPage{}, ErrRebuildCleanupBounds
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	condition := pg.Bool(true)
	if after != "" {
		condition = rebuildRuns.RunID.GT(pg.Text(after))
	}
	statement := rebuildRunQuery().WHERE(condition).ORDER_BY(rebuildRuns.RunID.ASC()).LIMIT(int64(limit + 1))
	sql, args := statement.Sql()
	rows, err := r.pool.Query(ctx, sql, args...)
	if err != nil {
		return RebuildRunPage{}, err
	}
	defer rows.Close()
	page := RebuildRunPage{
		Items: make([]RebuildRunInfo, 0, limit+1),
	}
	for rows.Next() {
		run, scanErr := scanRebuildRun(rows)
		if scanErr != nil {
			return RebuildRunPage{}, scanErr
		}
		page.Items = append(page.Items, run)
	}
	if err = rows.Err(); err != nil {
		return RebuildRunPage{}, err
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		page.NextAfter = page.Items[limit-1].RunID
	}

	return page, nil
}
