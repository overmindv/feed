package main

import (
	"context"
	"errors"

	"github.com/overmindv/feed/internal/repository"
)

func protectRebuildOperation(ctx context.Context, store *repository.Postgres, id string) (*repository.RebuildLease, error) {
	lease, err := store.ProtectRebuildRun(ctx, id)
	if err != nil {
		if errors.Is(err, repository.ErrRebuildRunClosed) || errors.Is(err, repository.ErrRebuildRunBusy) {
			return nil, err
		}

		return nil, errors.New("cannot protect Feed rebuild operation; check the database and retry")
	}

	return lease, nil
}
