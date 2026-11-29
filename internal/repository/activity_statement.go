package repository

import (
	"context"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/jackc/pgx/v5/pgconn"
)

type activityStatement struct {
	name string
	stmt pg.Statement
}

func (s activityStatement) exec(ctx context.Context, db sqlExecutor) (pgconn.CommandTag, error) {
	tag, err := exec(ctx, db, s.stmt)
	if err != nil {
		return tag, fmt.Errorf("%s: %w", s.name, err)
	}

	return tag, nil
}

// Запись в inbox и применение проекции остаются одним SQL statement.
func receiveEvent(source, eventID pg.StringExpression, optional bool) pg.CommonTableExpression {
	i := eventInbox
	stmt := i.INSERT(i.Source, i.EventID)
	if optional {
		stmt.QUERY(pg.SELECT(source, eventID).WHERE(eventID.IS_NOT_NULL()))
	} else {
		stmt.VALUES(source, eventID)
	}

	return pg.CTE("received").AS(stmt.ON_CONFLICT().DO_NOTHING().RETURNING(pg.Int32(1)))
}

func eventAccepted(eventID pg.StringExpression, received pg.CommonTableExpression) pg.BoolExpression {
	return eventID.IS_NULL().OR(pg.EXISTS(received.SELECT(pg.Int32(1))))
}
