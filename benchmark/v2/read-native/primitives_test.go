package main

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func BenchmarkReadPrimitives(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		var col uint64
		benchmarkPrimitiveRead(b, "SELECT toUInt64(number) FROM numbers(%d)", &col)
	})

	b.Run("int64", func(b *testing.B) {
		var col int64
		benchmarkPrimitiveRead(b, "SELECT toInt64(number) FROM numbers(%d)", &col)
	})

	b.Run("float64", func(b *testing.B) {
		var col float64
		benchmarkPrimitiveRead(b, "SELECT toFloat64(number) / 10 FROM numbers(%d)", &col)
	})

	b.Run("bool", func(b *testing.B) {
		var col bool
		benchmarkPrimitiveRead(b, "SELECT number %% 2 = 0 FROM numbers(%d)", &col)
	})

	b.Run("string", func(b *testing.B) {
		var col string
		benchmarkPrimitiveRead(b, "SELECT toString(number) FROM numbers(%d)", &col)
	})

	b.Run("date", func(b *testing.B) {
		var col time.Time
		benchmarkPrimitiveRead(b, "SELECT toDate('2024-01-01') + toIntervalDay(number %% 365) FROM numbers(%d)", &col)
	})

	b.Run("datetime", func(b *testing.B) {
		var col time.Time
		benchmarkPrimitiveRead(b, "SELECT toDateTime('2024-01-01 00:00:00') + toIntervalSecond(number %% 86400) FROM numbers(%d)", &col)
	})

	b.Run("nullable_int64", func(b *testing.B) {
		var col sql.NullInt64
		benchmarkPrimitiveRead(b, "SELECT if(number %% 2 = 0, NULL, toInt64(number)) FROM numbers(%d)", &col)
	})

	b.Run("nullable_string", func(b *testing.B) {
		var col sql.NullString
		benchmarkPrimitiveRead(b, "SELECT if(number %% 2 = 0, NULL, toString(number)) FROM numbers(%d)", &col)
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		var col sql.NullTime
		benchmarkPrimitiveRead(b, "SELECT if(number %% 2 = 0, NULL, toDateTime('2024-01-01 00:00:00') + toIntervalSecond(number %% 86400)) FROM numbers(%d)", &col)
	})
}

func benchmarkPrimitiveRead(b *testing.B, queryPattern string, dest ...any) {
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
		if err := rows.Scan(dest...); err != nil {
			b.Fatal(err)
		}
		i++
		if i == b.N {
			break
		}
	}
}
