package clickhouse

import (
	"context"
	"fmt"
	"reflect"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

func getColumnIndices(columns []string, rt reflect.Type) ([][]int, error) {
	fieldByCol := structIdx(rt)
	indices := make([][]int, len(columns))
	for i, name := range columns {
		idx, ok := fieldByCol[name]
		if !ok {
			return nil, fmt.Errorf("missing destination name %q in %s", name, rt)
		}
		indices[i] = idx
	}
	return indices, nil
}

func CollectRows[T any](ctx context.Context, conn driver.Conn, query string, args ...any) ([]T, error) {
	rt := reflect.TypeFor[T]()
	if k := rt.Kind(); k != reflect.Struct {
		return nil, &OpError{
			Op:  "CollectRows",
			Err: fmt.Errorf("T must be a struct type, got %s", k),
		}
	}

	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	indices, err := getColumnIndices(rows.Columns(), rt)
	if err != nil {
		return nil, &OpError{
			Op:  "CollectRows",
			Err: err,
		}
	}

	var base T
	scanDest := make([]any, len(indices))
	rv := reflect.ValueOf(&base).Elem()
	for i, idx := range indices {
		scanDest[i] = rv.FieldByIndex(idx).Addr().Interface()
	}

	var result []T
	for rows.Next() {
		if err := rows.Scan(scanDest...); err != nil {
			return nil, err
		}
		result = append(result, base)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return result, rows.Err()
}

func CollectOneRow[T any](ctx context.Context, conn driver.Conn, query string, args ...any) (T, error) {
	var result T

	rt := reflect.TypeFor[T]()
	if k := rt.Kind(); k != reflect.Struct {
		return result, &OpError{
			Op:  "CollectOneRow",
			Err: fmt.Errorf("T must be a struct type, got %s", k),
		}
	}

	row := conn.QueryRow(ctx, query, args...)

	indices, err := getColumnIndices(row.Columns(), rt)
	if err != nil {
		return result, &OpError{
			Op:  "CollectOneRow",
			Err: err,
		}
	}

	scanDest := make([]any, len(indices))
	rv := reflect.ValueOf(&result).Elem()
	for i, idx := range indices {
		scanDest[i] = rv.FieldByIndex(idx).Addr().Interface()
	}

	if err := row.Scan(scanDest...); err != nil {
		return result, err
	}
	return result, nil
}

func CollectValues[T any](ctx context.Context, conn driver.Conn, query string, args ...any) ([]T, error) {
	rows, err := conn.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if len(rows.Columns()) > 1 {
		return nil, &OpError{
			Op:  "CollectValues",
			Err: fmt.Errorf("query must return a single column, got %d columns", len(rows.Columns())),
		}
	}

	var result []T
	for rows.Next() {
		var val T
		if err := rows.Scan(&val); err != nil {
			return nil, err
		}
		result = append(result, val)
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func CollectOneValue[T any](ctx context.Context, conn driver.Conn, query string, args ...any) (T, error) {
	var result T
	row := conn.QueryRow(ctx, query, args...)
	if len(row.Columns()) > 1 {
		return result, &OpError{
			Op:  "CollectOneValue",
			Err: fmt.Errorf("query must return a single column, got %d columns", len(row.Columns())),
		}
	}
	if err := row.Scan(&result); err != nil {
		return result, err
	}
	return result, nil
}
