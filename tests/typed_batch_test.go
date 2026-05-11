package tests

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"
)

func TestTypedBatchAppend(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := GetNativeConnection(t, protocol, nil, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		})
		require.NoError(t, err)
		ctx := context.Background()

		const ddl = `
			CREATE TABLE test_typed_batch_append (
				  id         UInt64
				, name       String
				, age        Nullable(Int32)
				, tags       Array(String)
				, created_at DateTime
				, meta Map(String, Int32)
			) Engine MergeTree() ORDER BY tuple()
		`
		defer func() {
			conn.Exec(ctx, "DROP TABLE IF EXISTS test_typed_batch_append")
		}()
		require.NoError(t, conn.Exec(ctx, ddl))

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

		t.Run("append values", func(t *testing.T) {
			batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_typed_batch_append")
			require.NoError(t, err)

			typedBatch, err := clickhouse.NewTypedBatch[Row](batch)
			require.NoError(t, err)

			for _, row := range rows {
				require.NoError(t, typedBatch.AppendOneRow(&row))
			}
			require.Equal(t, len(rows), typedBatch.Rows())
			require.NoError(t, typedBatch.Send())

			result, err := conn.Query(ctx, "SELECT id, name, age, tags, created_at, meta FROM test_typed_batch_append ORDER BY id")
			require.NoError(t, err)
			defer result.Close()

			i := 0
			for ; result.Next(); i++ {
				var row Row
				require.NoError(t, result.ScanStruct(&row))
				require.Equal(t, rows[i], row, "row %d is not equal", i)
			}
			require.Equal(t, len(rows), i)
			require.NoError(t, result.Err())
		})

		t.Run("append nil pointer", func(t *testing.T) {
			batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_typed_batch_append")
			require.NoError(t, err)

			typedBatch, err := clickhouse.NewTypedBatch[Row](batch)
			require.NoError(t, err)

			err = typedBatch.AppendOneRow(nil)
			require.Equal(t, &clickhouse.OpError{
				Op:  "TypedBatch.Append",
				Err: fmt.Errorf("value must be a non-nil pointer, got nil"),
			}, err)
			require.Equal(t, 0, typedBatch.Rows())
			require.NoError(t, typedBatch.Abort())
		})

		t.Run("create with invalid type", func(t *testing.T) {
			batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_typed_batch_append")
			require.NoError(t, err)

			t.Run("pointer", func(t *testing.T) {
				_, err := clickhouse.NewTypedBatch[*Row](batch)
				require.Equal(t, &clickhouse.OpError{
					Op:  "NewTypedBatch",
					Err: fmt.Errorf("T must be a struct type, got %s", reflect.Ptr),
				}, err)
			})
			t.Run("int", func(t *testing.T) {
				_, err := clickhouse.NewTypedBatch[int](batch)
				require.Equal(t, &clickhouse.OpError{
					Op:  "NewTypedBatch",
					Err: fmt.Errorf("T must be a struct type, got %s", reflect.Int),
				}, err)
			})
			t.Run("slice", func(t *testing.T) {
				_, err := clickhouse.NewTypedBatch[[]Row](batch)
				require.Equal(t, &clickhouse.OpError{
					Op:  "NewTypedBatch",
					Err: fmt.Errorf("T must be a struct type, got %s", reflect.Slice),
				}, err)
			})
		})
	})
}
