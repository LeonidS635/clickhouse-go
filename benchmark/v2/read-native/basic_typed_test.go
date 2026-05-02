package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

func BenchmarkReadTyped(b *testing.B) {
	b.Run("string", benchmarkStringReadTyped)
	b.Run("random-without-array", benchmarkRandomTypedWithoutArray)
	b.Run("random", benchmarkRandomTyped)
}

func benchmarkRandomTypedWithoutArray(b *testing.B) {
	conn := getConnection()
	b.ResetTimer()
	rows, err := conn.Query(context.Background(), fmt.Sprintf(`SELECT number, randomString(25), now() FROM system.numbers LIMIT %d`, b.N))
	if err != nil {
		b.Fatal(err)
	}
	i := 0
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col4 time.Time
		)
		if err := rows.TypedScan(fields.UInt64.Into(&col1), fields.String.Into(&col2), fields.Time.Into(&col4)); err != nil {
			b.Fatal(err)
		}
		i++
		if i == b.N {
			break
		}
	}
}

func benchmarkRandomTyped(b *testing.B) {
	conn := getConnection()
	b.ResetTimer()
	rows, err := conn.Query(context.Background(), fmt.Sprintf(`SELECT number, randomString(25), array(1, 2, 3, 4, 5), now() FROM system.numbers LIMIT %d`, b.N))
	if err != nil {
		b.Fatal(err)
	}
	i := 0
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col3 []uint8
			col4 time.Time
		)
		if err := rows.TypedScan(fields.UInt64.Into(&col1), fields.String.Into(&col2), fields.SliceUInt8.Into(&col3), fields.Time.Into(&col4)); err != nil {
			b.Fatal(err)
		}
		i++
		if i == b.N {
			break
		}
	}
}

func benchmarkStringReadTyped(b *testing.B) {
	conn := getConnection()
	b.ResetTimer()
	rows, err := conn.Query(context.Background(), fmt.Sprintf(`SELECT toString(number) FROM numbers(%d)`, b.N))
	if err != nil {
		b.Fatal(err)
	}
	i := 0
	for rows.Next() {
		var (
			col1 string
		)
		if err := rows.TypedScan(fields.String.Into(&col1)); err != nil {
			b.Fatal(err)
		}
		i++
		if i == b.N {
			break
		}
	}
}
