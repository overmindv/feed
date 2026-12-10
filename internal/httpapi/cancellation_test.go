package httpapi

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/feed/internal/service"
)

const (
	feedErrorPath       = "/v1/feed"
	feedCursorErrorPath = feedErrorPath + "?cursor="
)

type interruptedFeedStore struct {
	repository.Repository
	failure error
}

func (s interruptedFeedStore) ListItems(context.Context, int, int) ([]domain.FeedItem, error) {
	return []domain.FeedItem{{
		Title: "partial fixture",
	}}, s.failure
}

func (s interruptedFeedStore) ListPage(context.Context, int, *domain.FeedCursor) (domain.FeedPage, error) {
	return domain.FeedPage{
		Items: []domain.FeedItem{{
			Title: "partial fixture",
		}},
	}, s.failure
}

type feedResponseProbe struct {
	*httptest.ResponseRecorder
	writes  int
	headers int
}

func (p *feedResponseProbe) WriteHeader(status int) {
	p.headers++
	p.ResponseRecorder.WriteHeader(status)
}

func (p *feedResponseProbe) Write(body []byte) (int, error) {
	p.writes++

	return p.ResponseRecorder.Write(body)
}

func TestFeedReadFailureDoesNotPublishPartialResponse(t *testing.T) {
	t.Parallel()
	for _, path := range []string{feedErrorPath, feedCursorErrorPath} {
		for _, failure := range []error{context.Canceled, context.DeadlineExceeded, errors.New("private fixture failure")} {
			t.Run(path+failure.Error(), func(t *testing.T) {
				t.Parallel()
				var logs bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&logs, nil))
				store := interruptedFeedStore{
					failure: fmt.Errorf("read interrupted: %w", failure),
				}
				svc := service.New(store)
				_, cause := svc.ListFeed(t.Context(), 1, 0)
				if !errors.Is(cause, failure) {
					t.Fatal("service lost the repository error", cause)
				}
				_, cause = svc.ListPage(t.Context(), 1, nil)
				if !errors.Is(cause, failure) {
					t.Fatal("cursor service lost the repository error", cause)
				}
				mux := http.NewServeMux()
				token := strings.Repeat("f", 32)
				Register(mux, svc, token, logger)
				request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil)
				request.Header.Set(serviceTokenHeader, token)
				response := httptest.NewRecorder()
				mux.ServeHTTP(response, request)
				body := response.Body.String()
				if response.Code != http.StatusInternalServerError || strings.Contains(body, "partial fixture") ||
					strings.Contains(body, failure.Error()) || !strings.Contains(body, "INTERNAL_ERROR") {
					t.Fatal("interrupted read became success or leaked details", response.Code, body)
				}
			})
		}
	}
}

func TestFeedDisconnectedRequestDoesNotWriteOrLog(t *testing.T) {
	t.Parallel()
	for _, path := range []string{feedErrorPath, feedCursorErrorPath} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			mux := http.NewServeMux()
			token := strings.Repeat("f", 32)
			Register(mux, service.New(interruptedFeedStore{
				failure: context.Canceled,
			}), token,
				slog.New(slog.NewTextHandler(&logs, nil)))
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			request := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
			request.Header.Set(serviceTokenHeader, token)
			response := &feedResponseProbe{
				ResponseRecorder: httptest.NewRecorder(),
			}
			mux.ServeHTTP(response, request)
			if response.headers != 0 || response.writes != 0 || response.Body.Len() != 0 || logs.Len() != 0 {
				t.Fatal("disconnected request produced a response or error log", response.headers, response.writes, logs.String())
			}
		})
	}
}

func TestFeedDeadlineStillReceivesError(t *testing.T) {
	t.Parallel()
	for _, path := range []string{feedErrorPath, feedCursorErrorPath} {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			var logs bytes.Buffer
			mux := http.NewServeMux()
			token := strings.Repeat("f", 32)
			Register(mux, service.New(interruptedFeedStore{
				failure: context.DeadlineExceeded,
			}), token,
				slog.New(slog.NewTextHandler(&logs, nil)))
			ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()
			request := httptest.NewRequestWithContext(ctx, http.MethodGet, path, nil)
			request.Header.Set(serviceTokenHeader, token)
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != http.StatusInternalServerError || strings.Contains(response.Body.String(), "partial fixture") {
				t.Fatal("deadline was mistaken for a disconnected client", response.Code, response.Body.String())
			}
		})
	}
}
