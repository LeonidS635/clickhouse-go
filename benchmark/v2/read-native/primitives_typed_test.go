package main

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

func BenchmarkReadPrimitivesTyped(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		var col uint64
		benchmarkPrimitiveReadTyped(b, "SELECT toUInt64(number) FROM numbers(%d)", fields.UInt64.Into(&col))
	})

	b.Run("int64", func(b *testing.B) {
		var col int64
		benchmarkPrimitiveReadTyped(b, "SELECT toInt64(number) FROM numbers(%d)", fields.Int64.Into(&col))
	})

	b.Run("float64", func(b *testing.B) {
		var col float64
		benchmarkPrimitiveReadTyped(b, "SELECT toFloat64(number) / 10 FROM numbers(%d)", fields.Float64.Into(&col))
	})

	b.Run("bool", func(b *testing.B) {
		var col bool
		benchmarkPrimitiveReadTyped(b, "SELECT number %% 2 = 0 FROM numbers(%d)", fields.Bool.Into(&col))
	})

	b.Run("string", func(b *testing.B) {
		var col string
		benchmarkPrimitiveReadTyped(b, "SELECT toString(number) FROM numbers(%d)", fields.String.Into(&col))
	})

	b.Run("date", func(b *testing.B) {
		var col time.Time
		benchmarkPrimitiveReadTyped(b, "SELECT toDate('2024-01-01') + toIntervalDay(number %% 365) FROM numbers(%d)", fields.Time.Into(&col))
	})

	b.Run("datetime", func(b *testing.B) {
		var col time.Time
		benchmarkPrimitiveReadTyped(b, "SELECT toDateTime('2024-01-01 00:00:00') + toIntervalSecond(number %% 86400) FROM numbers(%d)", fields.Time.Into(&col))
	})

	b.Run("nullable_int64", func(b *testing.B) {
		var col sql.NullInt64
		benchmarkPrimitiveReadTyped(b, "SELECT if(number %% 2 = 0, NULL, toInt64(number)) FROM numbers(%d)", fields.SQLNullInt64.Into(&col))
	})

	b.Run("nullable_string", func(b *testing.B) {
		var col sql.NullString
		benchmarkPrimitiveReadTyped(b, "SELECT if(number %% 2 = 0, NULL, toString(number)) FROM numbers(%d)", fields.SQLNullString.Into(&col))
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		var col sql.NullTime
		benchmarkPrimitiveReadTyped(b, "SELECT if(number %% 2 = 0, NULL, toDateTime('2024-01-01 00:00:00') + toIntervalSecond(number %% 86400)) FROM numbers(%d)", fields.SQLNullTime.Into(&col))
	})
}

func benchmarkPrimitiveReadTyped(b *testing.B, queryPattern string, dest ...fields.ScanField) {
	conn := getConnection()
	b.ReportAllocs()
	b.ResetTimer()
	rows, err := conn.Query(context.Background(), fmt.Sprintf(queryPattern, b.N))
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()

	i := 0
	for rows.Next() {
		if err := rows.TypedScan(dest...); err != nil {
			b.Fatal(err)
		}
		i++
		if i == b.N {
			break
		}
	}
}
