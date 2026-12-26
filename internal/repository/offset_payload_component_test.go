package repository_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/feed/internal/httpapi"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/feed/internal/service"
)

const offsetFixtureCount = 100

func offsetPayloadFixture(tb testing.TB, payloadBytes int) *pgxpool.Pool {
	tb.Helper()
	if payloadBytes < 1024 || payloadBytes > 512*1024 {
		tb.Fatal("payload fixture size out of bounds")
	}
	pool := feedTestPool(tb)
	_, seedErr := pool.Exec(tb.Context(), `
		INSERT INTO feed_items (id,source,event_key,kind,aggregate_type,aggregate_id,
			occurred_at,title,text,href,raw_payload)
		SELECT id,'task',id::text,'task.published','task',id::text,
			'2026-12-01 00:00:00Z'::timestamptz-n*interval '1 second',
			'Task-'||n,'Short','/tasks/'||id,jsonb_build_object('padding',repeat('x',$1::integer-15))
		FROM (SELECT n,('a0000000-0000-4000-8000-'||lpad(n::text,12,'0'))::uuid id
			FROM generate_series(1,100) n) fixtures`, payloadBytes)
	if seedErr != nil {
		tb.Fatal(seedErr)
	}
	for _, query := range []string{
		`INSERT INTO feed_items (source,event_key,kind,aggregate_type,aggregate_id,
			occurred_at,title,href,raw_payload,catalog_revision,visibility_keys)
		VALUES ('catalog','topic:hidden','topic.created','topic','hidden',
			'2026-12-02 00:00:00Z','Hidden','/topics/hidden','{}',1,ARRAY['topic:hidden'])`,
		`INSERT INTO feed_catalog_visibility (resource_key,catalog_revision,aggregate_version,visible,fence_revision)
		VALUES ('topic:hidden',2,2,false,2)`,
		`INSERT INTO feed_material_state (material_id,id,aggregate_version,revision_id,title,occurred_at)
		VALUES ('b0000000-0000-4000-8000-000000000001','c0000000-0000-4000-8000-000000000001',
			1,'b0000000-0000-4000-8000-000000000002','Material','2026-11-30 23:59:58.5Z'),
			('b0000000-0000-4000-8000-000000000003','c0000000-0000-4000-8000-000000000003',
			1,NULL,NULL,'2026-12-02 00:00:00Z')`,
	} {
		if _, execErr := pool.Exec(tb.Context(), query); execErr != nil {
			tb.Fatal(execErr)
		}
	}

	return pool
}

func expectedOffsetItems(material bool, limit, offset int) []domain.FeedItem {
	base := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	items := make([]domain.FeedItem, 0, offsetFixtureCount+1)
	for n := 1; n <= offsetFixtureCount; n++ {
		id := fmt.Sprintf("a0000000-0000-4000-8000-%012d", n)
		items = append(items, domain.FeedItem{
			ID: id, Source: "task", EventKey: id, Kind: "task.published",
			AggregateType: "task", AggregateID: id, OccurredAt: base.Add(-time.Duration(n) * time.Second),
			Title: fmt.Sprintf("Task-%d", n), Text: "Short", Href: "/tasks/" + id,
		})
	}
	if material {
		id := "b0000000-0000-4000-8000-000000000001"
		items = slices.Insert(items, 1, domain.FeedItem{
			ID: "c0000000-0000-4000-8000-000000000001", Source: "material", EventKey: id,
			Kind: "material.published", AggregateType: "material", AggregateID: id,
			OccurredAt: base.Add(-1500 * time.Millisecond), Title: "Material", Href: "/materials/" + id,
		})
	}
	offset = min(offset, len(items))

	return items[offset:min(offset+limit, len(items))]
}

func offsetHTTPBody(tb testing.TB, store *repository.Postgres, material bool, limit, offset int) []byte {
	tb.Helper()
	fixtureToken := uuid.NewString()
	api := http.NewServeMux()
	httpapi.Register(api, service.New(store), fixtureToken, slog.New(slog.NewTextHandler(io.Discard, nil)))
	request := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/feed?limit=%d&offset=%d", limit, offset), nil)
	request.Header.Set("X-Feed-Service-Token", fixtureToken)
	response := httptest.NewRecorder()
	api.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		tb.Fatal("offset HTTP failed", response.Code)
	}
	type card struct {
		ID          string `json:"id"`
		Kind        string `json:"kind"`
		Title       string `json:"title"`
		Text        string `json:"text"`
		Href        string `json:"href"`
		ActorUserID string `json:"actorUserId"`
		OccurredAt  string `json:"occurredAt"`
	}
	want := struct {
		Items  []card `json:"items"`
		Limit  int    `json:"limit"`
		Offset int    `json:"offset"`
	}{Items: make([]card, 0, limit), Limit: limit, Offset: offset}
	for _, item := range expectedOffsetItems(material, limit, offset) {
		want.Items = append(want.Items, card{
			ID: item.ID, Kind: item.Kind, Title: item.Title, Text: item.Text, Href: item.Href,
			ActorUserID: item.ActorUserID, OccurredAt: item.OccurredAt.In(time.Local).Format(time.RFC3339),
		})
	}
	expected, encodeErr := json.Marshal(want)
	if encodeErr != nil {
		tb.Fatal(encodeErr)
	}
	expected = append(expected, '\n')
	if !bytes.Equal(response.Body.Bytes(), expected) {
		var actual struct {
			Items []card `json:"items"`
		}
		if decodeErr := json.Unmarshal(response.Body.Bytes(), &actual); decodeErr != nil {
			tb.Fatal("decode fixture HTTP response", decodeErr)
		}
		if len(actual.Items) > 0 && len(want.Items) > 0 {
			tb.Log("first actual card", actual.Items[0], "expected", want.Items[0])
		}
		tb.Fatal("offset HTTP card fields, visibility or order changed")
	}

	return response.Body.Bytes()
}

//nolint:paralleltest // Миграции Parker меняют глобальное состояние Goose.
func TestOffsetCardsStayStableAcrossPayloadSizes(t *testing.T) {
	for _, size := range []int{1024, 64 * 1024, 512 * 1024} {
		pool := offsetPayloadFixture(t, size)
		for _, material := range []bool{false, true} {
			store := repository.New(pool, material)
			for _, limit := range []int{1, 50, 100} {
				for _, offset := range []int{0, 1, 100} {
					t.Run(fmt.Sprintf("bytes_%d/material_%t/limit_%d/offset_%d", size, material, limit, offset), func(t *testing.T) {
						items, listErr := store.ListItems(t.Context(), limit, offset)
						if listErr != nil {
							t.Fatal(listErr)
						}
						for i := range items {
							items[i].RawPayload = nil
							items[i].OccurredAt = items[i].OccurredAt.UTC()
						}
						if !reflect.DeepEqual(items, expectedOffsetItems(material, limit, offset)) {
							t.Fatal("offset item metadata or order changed")
						}
						offsetHTTPBody(t, store, material, limit, offset)
					})
				}
			}
		}
		var count, low, high int
		checkErr := pool.QueryRow(t.Context(), `SELECT count(*), min(octet_length(raw_payload::text)),
			max(octet_length(raw_payload::text)) FROM feed_items WHERE source='task'`).Scan(&count, &low, &high)
		if checkErr != nil || count != offsetFixtureCount || low != size || high != size {
			t.Fatal("reading changed stored payloads", count, low, high, checkErr)
		}
	}
}

type offsetCountedConn struct {
	net.Conn
	received *atomic.Int64
}

func (c *offsetCountedConn) Read(buffer []byte) (int, error) {
	n, readErr := c.Conn.Read(buffer)
	c.received.Add(int64(n))

	return n, readErr
}

func offsetCountedPool(tb testing.TB, base *pgxpool.Pool, received *atomic.Int64) *pgxpool.Pool {
	tb.Helper()
	config := base.Config().Copy()
	config.MaxConns = 1
	dial := config.ConnConfig.DialFunc
	config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		connection, dialErr := dial(ctx, network, address)
		if dialErr != nil {
			return nil, dialErr
		}

		return &offsetCountedConn{Conn: connection, received: received}, nil
	}
	pool, poolErr := pgxpool.NewWithConfig(tb.Context(), config)
	if poolErr != nil {
		tb.Fatal(poolErr)
	}
	tb.Cleanup(pool.Close)

	return pool
}

func BenchmarkOffsetPayloadProjection(b *testing.B) {
	for _, size := range []int{1024, 64 * 1024, 512 * 1024} {
		b.Run(fmt.Sprintf("bytes_%d", size), func(b *testing.B) {
			base := offsetPayloadFixture(b, size)
			var received atomic.Int64
			pool := offsetCountedPool(b, base, &received)
			for _, material := range []bool{false, true} {
				store := repository.New(pool, material)
				for _, limit := range []int{1, 50, 100} {
					b.Run(fmt.Sprintf("material_%t/limit_%d", material, limit), func(b *testing.B) {
						if _, warmErr := store.ListItems(b.Context(), limit, 0); warmErr != nil {
							b.Fatal(warmErr)
						}
						before := received.Load()
						b.ReportAllocs()
						b.ResetTimer()
						for range b.N {
							items, listErr := store.ListItems(b.Context(), limit, 0)
							if listErr != nil || len(items) != limit {
								b.Fatal("offset benchmark returned incomplete items", len(items), listErr)
							}
						}
						b.StopTimer()
						// Входящие байты PostgreSQL после прогрева; HTTP считаем отдельно.
						b.ReportMetric(float64(received.Load()-before)/float64(b.N), "pg-read-B/op")
						body := offsetHTTPBody(b, store, material, limit, 0)
						b.ReportMetric(float64(len(body)), "http-B/response")
					})
				}
			}
		})
	}
}
