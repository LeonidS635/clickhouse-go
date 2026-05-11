package main

import (
	"context"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func BenchmarkCollectRows(b *testing.B) {
	b.Run("multilpe-rows", benchmarkMultipleRows)
	b.Run("single-row", benchmarkSingleRow)
}

func benchmarkMultipleRows(b *testing.B) {
	type result struct {
		Number       uint64    `ch:"col1"`
		RandomString string    `ch:"col2"`
		Array        []uint8   `ch:"col3"`
		Now          time.Time `ch:"col4"`
	}

	conn := getConnection()
	b.ResetTimer()

	rows, err := clickhouse.CollectRows[result](
		context.Background(),
		conn,
		`SELECT number as col1, randomString(25) as col2, array(1, 2, 3, 4, 5) as col3, now() as col4 FROM system.numbers LIMIT ?`,
		b.N,
	)
	if err != nil {
		b.Fatal(err)
	}
	_ = rows
}

func benchmarkSingleRow(b *testing.B) {
	type result struct {
		Number       uint64    `ch:"col1"`
		RandomString string    `ch:"col2"`
		Array        []uint8   `ch:"col3"`
		Now          time.Time `ch:"col4"`
	}

	conn := getConnection()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		row, err := clickhouse.CollectOneRow[result](
			context.Background(),
			conn,
			`SELECT number as col1, randomString(25) as col2, array(1, 2, 3, 4, 5) as col3, now() as col4 FROM system.numbers LIMIT 1`,
		)
		if err != nil {
			b.Fatal(err)
		}
		_ = row
	}
}
