package main

import (
	"context"
	"testing"
	"time"
)

func BenchmarkStructScan(b *testing.B) {
	b.Run("multilpe-rows", benchmarkMultipleRowsStructScan)
	b.Run("single-row", benchmarkSingleRowStructScan)
}

func benchmarkMultipleRowsStructScan(b *testing.B) {
	type result struct {
		Number       uint64    `ch:"col1"`
		RandomString string    `ch:"col2"`
		Array        []uint8   `ch:"col3"`
		Now          time.Time `ch:"col4"`
	}

	conn := getConnection()
	b.ResetTimer()

	rows, err := conn.Query(
		context.Background(),
		`SELECT number as col1, randomString(25) as col2, array(1, 2, 3, 4, 5) as col3, now() as col4 FROM system.numbers LIMIT ?`,
		b.N,
	)
	if err != nil {
		b.Fatal(err)
	}
	defer rows.Close()

	var results []result
	for rows.Next() {
		var r result
		if err := rows.ScanStruct(&r); err != nil {
			b.Fatal(err)
		}
		results = append(results, r)
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
}

func benchmarkSingleRowStructScan(b *testing.B) {
	type result struct {
		Number       uint64    `ch:"col1"`
		RandomString string    `ch:"col2"`
		Array        []uint8   `ch:"col3"`
		Now          time.Time `ch:"col4"`
	}

	conn := getConnection()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		row := conn.QueryRow(
			context.Background(),
			`SELECT number as col1, randomString(25) as col2, array(1, 2, 3, 4, 5) as col3, now() as col4 FROM system.numbers LIMIT 1`,
		)
		var r result
		if err := row.ScanStruct(&r); err != nil {
			b.Fatal(err)
		}
		_ = r
	}
}
