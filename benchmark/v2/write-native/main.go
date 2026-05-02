package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

const ddl = `
CREATE TABLE benchmark (
	  Col1 UInt64
	, Col2 String
	, Col3 Array(UInt8)
	, Col4 DateTime
) Engine Null
`

func benchmark(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	for i := 0; i < 1_000_000; i++ {
		err := batch.Append(
			uint64(123),
			"Golang SQL database driver",
			[]uint8{1, 2, 3, 4, 5, 6, 7, 8, 9},
			time.Now(),
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

func benchmarkFromPtr(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	var (
		uint64Value = uint64(123)
		stringValue = "Golang SQL database driver"
		sliceValue  = []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9}
		timeValue   = time.Now()
	)

	for i := 0; i < 1_000_000; i++ {
		err := batch.Append(
			&uint64Value,
			&stringValue,
			&sliceValue,
			&timeValue,
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

func benchmarkFromPtrWithoutArray(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	var (
		uint64Value = uint64(123)
		stringValue = "Golang SQL database driver"
		timeValue   = time.Now()
	)

	for i := 0; i < 1_000_000; i++ {
		err := batch.Append(
			&uint64Value,
			&stringValue,
			&timeValue,
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

// Typed

func benchmarkTyped(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	for i := 0; i < 1_000_000; i++ {
		err := batch.TypedAppend(
			fields.UInt64.From(uint64(123)),
			fields.String.From("Golang SQL database driver"),
			fields.SliceUInt8.From([]uint8{1, 2, 3, 4, 5, 6, 7, 8, 9}),
			fields.Time.From(time.Now()),
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

func benchmarkTypedFromPtr(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	var (
		uint64Value = uint64(123)
		stringValue = "Golang SQL database driver"
		sliceValue  = []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9}
		timeValue   = time.Now()
	)

	for i := uint64(0); i < 1_000_000; i++ {
		err := batch.TypedAppend(
			fields.UInt64.FromPtr(&uint64Value),
			fields.String.FromPtr(&stringValue),
			fields.SliceUInt8.FromPtr(&sliceValue),
			fields.Time.FromPtr(&timeValue),
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

func benchmarkTypedFromPtrWithoutArray(conn clickhouse.Conn) error {
	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		return err
	}

	var (
		uint64Value = uint64(123)
		stringValue = "Golang SQL database driver"
		timeValue   = time.Now()
	)

	for i := uint64(0); i < 1_000_000; i++ {
		err := batch.TypedAppend(
			fields.UInt64.FromPtr(&uint64Value),
			fields.String.FromPtr(&stringValue),
			fields.Time.FromPtr(&timeValue),
		)
		if err != nil {
			return err
		}
	}
	return batch.Send()
}

func main() {
	var (
		ctx       = context.Background()
		conn, err = clickhouse.Open(&clickhouse.Options{
			Addr: []string{"127.0.0.1:9000"},
			Auth: clickhouse.Auth{
				Database: "default",
				Username: "default",
				Password: "",
			},
			//Debug:           true,
			DialTimeout:     time.Second,
			MaxOpenConns:    10,
			MaxIdleConns:    5,
			ConnMaxLifetime: time.Hour,
		})
	)
	if err != nil {
		log.Fatal(err)
	}
	if err := conn.Exec(ctx, "DROP TABLE IF EXISTS benchmark"); err != nil {
		log.Fatal(err)
	}
	if err := conn.Exec(ctx, ddl); err != nil {
		log.Fatal(err)
	}

	start := time.Now()
	if err := benchmark(conn); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("BenchmarkWrite-16 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkFromPtr(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkWriteFromPtr-16 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkFromPtrWithoutArray(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkWriteFromPtrWithoutArray-16 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkTyped(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkWriteTyped-16 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkTyped(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkWriteFromPtr-16 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkTypedFromPtrWithoutArray(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkWriteFromPtrWithoutArray-16 1 %f s/op\n", time.Since(start).Seconds())
}
