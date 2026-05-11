package tests

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"
)

func pointerTo[T any](v T) *T {
	return &v
}

func TestCollect(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		require.NoError(t, err)
		ctx := context.Background()

		const ddl = `
			CREATE TABLE test_collect_rows (
				  id   UInt64
				, name String
				, age  Nullable(Int32)
				, tags Array(String)
				, created_at DateTime
				, meta Map(String, Int32)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_collect_rows")
		}()

		require.NoError(t, conn.Exec(ctx, ddl))
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_collect_rows")
		require.NoError(t, err)

		type (
			Info struct {
				Tags      []string   `ch:"tags"`
				CreatedAt *time.Time `ch:"created_at"`
			}
			Row struct {
				ID   uint64           `ch:"id"`
				Name string           `ch:"name"`
				Age  *int32           `ch:"age"`
				Info                  // embedded
				Meta map[string]int32 `ch:"meta"`
			}
		)

		rows := []Row{
			{
				ID:   1,
				Name: "alice",
				Age:  pointerTo[int32](10),
				Info: Info{
					Tags:      []string{"a", "b"},
					CreatedAt: pointerTo(time.Date(2026, time.May, 1, 10, 30, 0, 0, time.UTC)),
				},
				Meta: map[string]int32{"x": 1, "y": 2},
			},
			{
				ID:   2,
				Name: "bob",
				Age:  pointerTo[int32](20),
				Info: Info{
					Tags:      []string{"c"},
					CreatedAt: pointerTo(time.Now().UTC().Truncate(time.Second)),
				},
				Meta: map[string]int32{"z": 3},
			},
			{
				ID:   3,
				Name: "carol",
				Age:  nil,
				Info: Info{
					Tags:      []string{},
					CreatedAt: pointerTo(time.Unix(0, 0).UTC()),
				},
				Meta: map[string]int32{},
			},
		}

		for _, r := range rows {
			require.NoError(t, batch.Append(
				r.ID, r.Name, r.Age, r.Info.Tags, r.Info.CreatedAt, r.Meta,
			))
		}
		require.Equal(t, len(rows), batch.Rows())
		require.NoError(t, batch.Send())

		t.Run("CollectRows", func(t *testing.T) {
			t.Run("all rows", func(t *testing.T) {
				result, err := clickhouse.CollectRows[Row](ctx, conn, "SELECT id, age, tags, name, meta, created_at FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Len(t, result, len(rows))

				for i := range result {
					require.Equal(t, rows[i].ID, result[i].ID, "IDs are not equal for row %d", i)
					require.Equal(t, rows[i].Name, result[i].Name, "Names are not equal for row %d", i)
					require.Equal(t, rows[i].Age, result[i].Age, "Ages are not equal for row %d", i)
					require.Equal(t, rows[i].Info.Tags, result[i].Info.Tags, "Tags are not equal for row %d", i)
					require.Equal(t, rows[i].Info.CreatedAt, result[i].Info.CreatedAt, "CreatedAt are not equal for row %d", i)
					require.Equal(t, rows[i].Meta, result[i].Meta, "Meta are not equal for row %d", i)
				}
			})

			t.Run("no rows", func(t *testing.T) {
				result, err := clickhouse.CollectRows[Row](ctx, conn, "SELECT id, age, tags, name, meta, created_at FROM test_collect_rows WHERE id = 0")
				require.NoError(t, err)
				require.Len(t, result, 0)
			})
		})

		t.Run("CollectOneRow", func(t *testing.T) {
			t.Run("each row", func(t *testing.T) {
				for i, row := range rows {
					result, err := clickhouse.CollectOneRow[Row](ctx, conn, "SELECT tags, age, created_at, name, id, meta FROM test_collect_rows WHERE id = ?", row.ID)
					require.NoError(t, err)

					require.Equal(t, row.ID, result.ID, "IDs are not equal for row %d", i)
					require.Equal(t, row.Name, result.Name, "Names are not equal for row %d", i)
					require.Equal(t, row.Age, result.Age, "Ages are not equal for row %d", i)
					require.Equal(t, row.Info.Tags, result.Info.Tags, "Tags are not equal for row %d", i)
					require.Equal(t, row.Info.CreatedAt, result.Info.CreatedAt, "CreatedAt are not equal for row %d", i)
					require.Equal(t, row.Meta, result.Meta, "Meta are not equal for row %d", i)
				}
			})

			t.Run("first row", func(t *testing.T) {
				result, err := clickhouse.CollectOneRow[Row](ctx, conn, "SELECT meta, id, age, created_at, name, tags FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Equal(t, rows[0].ID, result.ID)
				require.Equal(t, rows[0].Name, result.Name)
				require.Equal(t, rows[0].Age, result.Age)
				require.Equal(t, rows[0].Info.Tags, result.Info.Tags)
				require.Equal(t, rows[0].Info.CreatedAt, result.Info.CreatedAt)
				require.Equal(t, rows[0].Meta, result.Meta)
			})

			t.Run("no rows", func(t *testing.T) {
				result, err := clickhouse.CollectOneRow[Row](ctx, conn, "SELECT tags, name, age, created_at, id, meta FROM test_collect_rows WHERE id = 0")
				require.Error(t, err)
				require.Equal(t, sql.ErrNoRows, err)
				require.Empty(t, result)
			})
		})

		t.Run("CollectValues", func(t *testing.T) {
			t.Run("simple values", func(t *testing.T) {
				result, err := clickhouse.CollectValues[string](ctx, conn, "SELECT name FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Len(t, result, len(rows))

				for i := range result {
					require.Equal(t, rows[i].Name, result[i], "Names are not equal for row %d", i)
				}
			})

			t.Run("pointer values", func(t *testing.T) {
				result, err := clickhouse.CollectValues[*int32](ctx, conn, "SELECT age FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Len(t, result, len(rows))

				for i := range result {
					require.Equal(t, rows[i].Age, result[i], "Ages are not equal for row %d", i)
				}
			})

			t.Run("complex values", func(t *testing.T) {
				result, err := clickhouse.CollectValues[[]string](ctx, conn, "SELECT tags FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Len(t, result, len(rows))

				for i := range result {
					require.Equal(t, rows[i].Info.Tags, result[i], "Tags are not equal for row %d", i)
				}
			})

			t.Run("no rows", func(t *testing.T) {
				result, err := clickhouse.CollectValues[string](ctx, conn, "SELECT name FROM test_collect_rows WHERE id = 0")
				require.NoError(t, err)
				require.Len(t, result, 0)
			})

			t.Run("multiple columns", func(t *testing.T) {
				result, err := clickhouse.CollectValues[string](ctx, conn, "SELECT name, age FROM test_collect_rows ORDER BY id")
				require.Error(t, err)
				require.Equal(t, &clickhouse.OpError{
					Op:  "CollectValues",
					Err: fmt.Errorf("query must return a single column, got 2 columns"),
				}, err)
				require.Empty(t, result)
			})
		})

		t.Run("CollectOneValue", func(t *testing.T) {
			t.Run("simple value", func(t *testing.T) {
				result, err := clickhouse.CollectOneValue[string](ctx, conn, "SELECT name FROM test_collect_rows ORDER BY id")
				require.NoError(t, err)
				require.Equal(t, rows[0].Name, result)
			})

			t.Run("pointer value", func(t *testing.T) {
				result, err := clickhouse.CollectOneValue[*int32](ctx, conn, "SELECT age FROM test_collect_rows WHERE id = 2")
				require.NoError(t, err)
				require.Equal(t, rows[1].Age, result)
			})

			t.Run("complex value", func(t *testing.T) {
				result, err := clickhouse.CollectOneValue[[]string](ctx, conn, "SELECT tags FROM test_collect_rows WHERE id = 3")
				require.NoError(t, err)
				require.Equal(t, rows[2].Info.Tags, result)
			})

			t.Run("no rows", func(t *testing.T) {
				result, err := clickhouse.CollectOneValue[string](ctx, conn, "SELECT name FROM test_collect_rows WHERE id = 0")
				require.Error(t, err)
				require.Equal(t, sql.ErrNoRows, err)
				require.Empty(t, result)
			})

			t.Run("multiple columns", func(t *testing.T) {
				result, err := clickhouse.CollectOneValue[string](ctx, conn, "SELECT name, age FROM test_collect_rows ORDER BY id")
				require.Error(t, err)
				require.Equal(t, &clickhouse.OpError{
					Op:  "CollectOneValue",
					Err: fmt.Errorf("query must return a single column, got 2 columns"),
				}, err)
				require.Empty(t, result)
			})
		})
	})
}
