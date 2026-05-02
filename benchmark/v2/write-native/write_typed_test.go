package main

import (
	"context"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

func BenchmarkWriteTyped(b *testing.B) {
	b.Run("simple", benchmarkSimpleWriteTyped)
	b.Run("simple-ptr", benchmarkSimpleWriteTypedFromPtr)
	b.Run("simple-ptr-without-array", benchmarkSimpleWriteTypedFromPtrWithoutArray)
}

func benchmarkSimpleWriteTyped(b *testing.B) {
	conn := getConnection()

	if err := conn.Exec(context.Background(), "DROP TABLE IF EXISTS benchmark"); err != nil {
		b.Fatal(err)
	}
	const ddl = `
		CREATE TABLE benchmark (
			  Col1 UInt64
			, Col2 String
			, Col3 Array(UInt8)
			, Col4 DateTime
		) Engine Null
		`

	if err := conn.Exec(context.Background(), ddl); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
		if err != nil {
			b.Fatal(err)
		}
		for c := 0; c < 10_000_000; c++ {
			err := batch.TypedAppend(
				fields.UInt64.From(uint64(i)),
				fields.String.From("Golang SQL database driver"),
				fields.SliceUInt8.From([]uint8{1, 2, 3, 4, 5, 6, 7, 8, 9}),
				fields.Time.From(time.Now()),
			)
			if err != nil {
				b.Fatal(err)
			}
		}

		if err := batch.Send(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkSimpleWriteTypedFromPtr(b *testing.B) {
	conn := getConnection()

	if err := conn.Exec(context.Background(), "DROP TABLE IF EXISTS benchmark"); err != nil {
		b.Fatal(err)
	}
	const ddl = `
		CREATE TABLE benchmark (
			  Col1 UInt64
			, Col2 String
			, Col3 Array(UInt8)
			, Col4 DateTime
		) Engine Null
		`

	if err := conn.Exec(context.Background(), ddl); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
		if err != nil {
			b.Fatal(err)
		}

		var (
			uint64Value = uint64(i)
			stringValue = "Golang SQL database driver"
			sliceValue  = []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9}
			timeValue   = time.Now()
		)

		for c := 0; c < 10_000_000; c++ {
			err := batch.TypedAppend(
				fields.UInt64.FromPtr(&uint64Value),
				fields.String.FromPtr(&stringValue),
				fields.SliceUInt8.FromPtr(&sliceValue),
				fields.Time.FromPtr(&timeValue),
			)
			if err != nil {
				b.Fatal(err)
			}
		}

		if err := batch.Send(); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkSimpleWriteTypedFromPtrWithoutArray(b *testing.B) {
	conn := getConnection()

	if err := conn.Exec(context.Background(), "DROP TABLE IF EXISTS benchmark"); err != nil {
		b.Fatal(err)
	}
	const ddl = `
		CREATE TABLE benchmark (
			  Col1 UInt64
			, Col2 String
			, Col3 DateTime
		) Engine Null
		`

	if err := conn.Exec(context.Background(), ddl); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
		if err != nil {
			b.Fatal(err)
		}

		var (
			uint64Value = uint64(i)
			stringValue = "Golang SQL database driver"
			timeValue   = time.Now()
		)

		for c := 0; c < 10_000_000; c++ {
			err := batch.TypedAppend(
				fields.UInt64.FromPtr(&uint64Value),
				fields.String.FromPtr(&stringValue),
				fields.Time.FromPtr(&timeValue),
			)
			if err != nil {
				b.Fatal(err)
			}
		}

		if err := batch.Send(); err != nil {
			b.Fatal(err)
		}
	}
}
