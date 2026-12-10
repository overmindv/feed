package repository

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgconn/ctxwatch"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/parker"
)

type feedCancelWatch struct {
	ctxwatch.Handler
	ready chan struct{}
	once  *sync.Once
}

func (w feedCancelWatch) HandleCancel(ctx context.Context) {
	w.Handler.HandleCancel(ctx)
	w.once.Do(func() { close(w.ready) })
}

type feedCancelRows struct {
	pgx.Rows
	cancel  context.CancelFunc
	ready   <-chan struct{}
	scanned int
}

func (r *feedCancelRows) Scan(dest ...any) error {
	if err := r.Rows.Scan(dest...); err != nil {
		return err
	}
	r.scanned++
	if r.scanned == 1 {
		r.cancel()
		select {
		case <-r.ready:
		case <-time.After(5 * time.Second):
			return errors.New("fixture cancellation watcher did not run")
		}
	}

	return nil
}

type feedReadTrace struct {
	queries atomic.Int64
}

func (t *feedReadTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	t.queries.Add(1)

	return ctx
}

func (*feedReadTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

//nolint:paralleltest // Использует собственную схему и наблюдает отмену реального pgx.
func TestFeedReadPostgresCancellationReleasesPool(t *testing.T) {
	base := feedReadPool(t)
	if _, err := base.Exec(t.Context(), `INSERT INTO feed_items
		(source,event_key,kind,aggregate_type,aggregate_id,occurred_at,title,text,href,raw_payload)
		SELECT 'task',n::text,'task.published','task',n::text,
		'2026-12-06 00:00:00Z'::timestamptz-n*interval '1 second','Fixture',repeat('fixture ',4096),'/tasks/'||n,'{}'
		FROM generate_series(1,100) n`); err != nil {
		t.Fatal(err)
	}
	config := base.Config().Copy()
	config.MaxConns = 1
	ready := make(chan struct{})
	var once sync.Once
	buildWatcher := config.ConnConfig.BuildContextWatcherHandler
	config.ConnConfig.BuildContextWatcherHandler = func(connection *pgconn.PgConn) ctxwatch.Handler {
		return feedCancelWatch{
			Handler: buildWatcher(connection),
			ready:   ready,
			once:    &once,
		}
	}
	trace := &feedReadTrace{}
	config.ConnConfig.Tracer = trace
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	query, args := feedItemsQuery(false, domain.MaxPageSize, 0).Sql()
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		t.Fatal(err)
	}
	// Строки больше буфера pgx: после первой Scan остается незавершенное чтение.
	stream := &feedCancelRows{
		Rows:   rows,
		cancel: cancel,
		ready:  ready,
	}
	items, err := readFeedItems(stream)
	if !errors.Is(err, context.Canceled) || items != nil || stream.scanned < 1 || stream.scanned >= domain.MaxPageSize {
		t.Fatal("mid-stream cancellation returned a successful partial result", stream.scanned, len(items), err)
	}
	// Оборванное соединение удаляется асинхронно; доступность пула проверит запрос.
	before := trace.queries.Load()
	next, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	items, err = New(pool, false).ListItems(next, 1, 0)
	if err != nil || len(items) != 1 || items[0].Href != "/tasks/1" || trace.queries.Load()-before != 1 {
		t.Fatal("pool did not recover with a single successful query", len(items), err)
	}
	if pool.Stat().AcquiredConns() != 0 {
		t.Fatal("successful reading retained a pool connection")
	}
	for _, deadline := range []bool{false, true} {
		canceled, stop := context.WithCancel(t.Context())
		stop()
		wanted := context.Canceled
		if deadline {
			canceled, stop = context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			wanted = context.DeadlineExceeded
		}
		items, err = New(pool, false).ListItems(canceled, 1, 0)
		stop()
		if !errors.Is(err, wanted) || items != nil || pool.Stat().AcquiredConns() != 0 {
			t.Fatal("pre-query cancellation lost its cause or connection", len(items), err)
		}
	}
}

func feedReadPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("FEED_TEST_DSN")
	if dsn == "" {
		t.Skip("FEED_TEST_DSN is not set")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || !strings.HasSuffix(config.ConnConfig.Database, "_test") {
		t.Fatal("FEED_TEST_DSN must point to a dedicated database ending in _test")
	}
	admin, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := pgx.Identifier{"feed_read_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	if _, err = admin.Exec(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, dropErr := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); dropErr != nil {
			t.Error(dropErr)
		}
	})
	config.ConnConfig.RuntimeParams["search_path"] = schema
	registered := stdlib.RegisterConnConfig(config.ConnConfig)
	defer stdlib.UnregisterConnConfig(registered)
	if err = parker.RunMigrate("../../migrations", registered, "up"); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return pool
}
