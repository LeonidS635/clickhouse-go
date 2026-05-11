package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func BenchmarkScanValues(b *testing.B) {
	b.Run("multiple-values", benchmarkScanMultipleValues)
	b.Run("single-value", benchmarkScanSingleValue)
}

func benchmarkScanMultipleValues(b *testing.B) {
	conn := getConnection()

	b.Run("uint64", func(b *testing.B) {
		runScanMultipleValuesBenchmark[uint64](b, conn, fmt.Sprintf(`SELECT number FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("float64", func(b *testing.B) {
		runScanMultipleValuesBenchmark[float64](b, conn, fmt.Sprintf(`SELECT toFloat64(number) / 10 FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("bool", func(b *testing.B) {
		runScanMultipleValuesBenchmark[bool](b, conn, fmt.Sprintf(`SELECT number %% 2 = 0 FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("string", func(b *testing.B) {
		runScanMultipleValuesBenchmark[string](b, conn, fmt.Sprintf(`SELECT randomString(25) FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("time", func(b *testing.B) {
		runScanMultipleValuesBenchmark[time.Time](b, conn, fmt.Sprintf(`SELECT now() FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("array", func(b *testing.B) {
		runScanMultipleValuesBenchmark[[]uint8](b, conn, fmt.Sprintf(`SELECT array(1, 2, 3, 4, 5) FROM system.numbers LIMIT %d`, b.N))
	})
}

func runScanMultipleValuesBenchmark[T any](b *testing.B, conn clickhouse.Conn, query string) {
	b.ResetTimer()
	rows, err := conn.Query(context.Background(), query)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()

	var values []T
	for rows.Next() {
		var value T
		if err := rows.Scan(&value); err != nil {
			b.Fatal(err)
		}
		values = append(values, value)
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
}

func benchmarkScanSingleValue(b *testing.B) {
	conn := getConnection()

	b.Run("uint64", func(b *testing.B) {
		runScanSingleValueBenchmark[uint64](b, conn, `SELECT number FROM system.numbers LIMIT 1`)
	})
	b.Run("float64", func(b *testing.B) {
		runScanSingleValueBenchmark[float64](b, conn, `SELECT toFloat64(number) / 10 FROM system.numbers LIMIT 1`)
	})
	b.Run("bool", func(b *testing.B) {
		runScanSingleValueBenchmark[bool](b, conn, `SELECT number % 2 = 0 FROM system.numbers LIMIT 1`)
	})
	b.Run("string", func(b *testing.B) {
		runScanSingleValueBenchmark[string](b, conn, `SELECT randomString(25) FROM system.numbers LIMIT 1`)
	})
	b.Run("time", func(b *testing.B) {
		runScanSingleValueBenchmark[time.Time](b, conn, `SELECT now() FROM system.numbers LIMIT 1`)
	})
	b.Run("array", func(b *testing.B) {
		runScanSingleValueBenchmark[[]uint8](b, conn, `SELECT array(1, 2, 3, 4, 5) FROM system.numbers LIMIT 1`)
	})
}

func runScanSingleValueBenchmark[T any](b *testing.B, conn clickhouse.Conn, query string) {
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		row := conn.QueryRow(context.Background(), query)

		var value T
		if err := row.Scan(&value); err != nil {
			b.Fatal(err)
		}
		_ = value
	}
}
