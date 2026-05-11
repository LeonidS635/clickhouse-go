package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func BenchmarkCollectValues(b *testing.B) {
	b.Run("multiple-values", benchmarkCollectMultipleValues)
	b.Run("single-value", benchmarkCollectSingleValue)
}

func benchmarkCollectMultipleValues(b *testing.B) {
	conn := getConnection()

	b.Run("uint64", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[uint64](b, conn, fmt.Sprintf(`SELECT number FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("float64", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[float64](b, conn, fmt.Sprintf(`SELECT toFloat64(number) / 10 FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("bool", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[bool](b, conn, fmt.Sprintf(`SELECT number %%2 = 0 FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("string", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[string](b, conn, fmt.Sprintf(`SELECT randomString(25) FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("time", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[time.Time](b, conn, fmt.Sprintf(`SELECT now() FROM system.numbers LIMIT %d`, b.N))
	})
	b.Run("array", func(b *testing.B) {
		runCollectMultipleValuesBenchmark[[]uint8](b, conn, fmt.Sprintf(`SELECT array(1, 2, 3, 4, 5) FROM system.numbers LIMIT %d`, b.N))
	})
}

func runCollectMultipleValuesBenchmark[T any](b *testing.B, conn clickhouse.Conn, query string) {
	b.ResetTimer()
	values, err := clickhouse.CollectValues[T](context.Background(), conn, query)
	if err != nil {
		b.Fatal(err)
	}
	_ = values
}

func benchmarkCollectSingleValue(b *testing.B) {
	conn := getConnection()

	b.Run("uint64", func(b *testing.B) {
		runCollectSingleValueBenchmark[uint64](b, conn, `SELECT number FROM system.numbers LIMIT 1`)
	})
	b.Run("float64", func(b *testing.B) {
		runCollectSingleValueBenchmark[float64](b, conn, `SELECT toFloat64(number) / 10 FROM system.numbers LIMIT 1`)
	})
	b.Run("bool", func(b *testing.B) {
		runCollectSingleValueBenchmark[bool](b, conn, `SELECT number % 2 = 0 FROM system.numbers LIMIT 1`)
	})
	b.Run("string", func(b *testing.B) {
		runCollectSingleValueBenchmark[string](b, conn, `SELECT randomString(25) FROM system.numbers LIMIT 1`)
	})
	b.Run("time", func(b *testing.B) {
		runCollectSingleValueBenchmark[time.Time](b, conn, `SELECT now() FROM system.numbers LIMIT 1`)
	})
	b.Run("array", func(b *testing.B) {
		runCollectSingleValueBenchmark[[]uint8](b, conn, `SELECT array(1, 2, 3, 4, 5) FROM system.numbers LIMIT 1`)
	})
}

func runCollectSingleValueBenchmark[T any](b *testing.B, conn clickhouse.Conn, query string) {
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		value, err := clickhouse.CollectOneValue[T](context.Background(), conn, query)
		if err != nil {
			b.Fatal(err)
		}
		_ = value
	}
}
