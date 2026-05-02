package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

func benchmarkRead(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `
SELECT
	number
	, randomString(25)
	, array(1, 2, 3, 4, 5)
	, now()
FROM system.numbers LIMIT 1000000
`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col3 []uint8
			col4 time.Time
		)
		if err := rows.Scan(&col1, &col2, &col3, &col4); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkReadWithoutArray(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `
SELECT
	number
	, randomString(25)
	, now()
FROM system.numbers LIMIT 1000000
`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col3 time.Time
		)
		if err := rows.Scan(&col1, &col2, &col3); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkString(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `SELECT toString(number) FROM numbers(500000000)`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 string
		)
		if err := rows.Scan(&col1); err != nil {
			return err
		}
	}
	return nil
}

// Typed

func benchmarkReadTyped(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `
SELECT
	number
	, randomString(25)
	, array(1, 2, 3, 4, 5)
	, now()
FROM system.numbers LIMIT 1000000
`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col3 []uint8
			col4 time.Time
		)
		if err := rows.TypedScan(fields.UInt64.Into(&col1), fields.String.Into(&col2), fields.SliceUInt8.Into(&col3), fields.Time.Into(&col4)); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkReadWithoutArrayTyped(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `
SELECT
	number
	, randomString(25)
	, now()
FROM system.numbers LIMIT 1000000
`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 uint64
			col2 string
			col3 time.Time
		)
		if err := rows.TypedScan(fields.UInt64.Into(&col1), fields.String.Into(&col2), fields.Time.Into(&col3)); err != nil {
			return err
		}
	}
	return nil
}

func benchmarkStringTyped(conn clickhouse.Conn) error {
	rows, err := conn.Query(context.Background(), `SELECT toString(number) FROM numbers(500000000)`)
	if err != nil {
		return err
	}
	for rows.Next() {
		var (
			col1 string
		)
		if err := rows.TypedScan(fields.String.Into(&col1)); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	conn, err := clickhouse.Open(&clickhouse.Options{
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
	if err != nil {
		log.Fatal(err)
	}

	// start := time.Now()
	// if err := benchmarkRead(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkRead 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkReadWithoutArray(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkReadWithoutArray 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkString(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkString 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkReadTyped(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkRead 1 %f s/op\n", time.Since(start).Seconds())

	// start := time.Now()
	// if err := benchmarkReadWithoutArrayTyped(conn); err != nil {
	// 	log.Fatal(err)
	// }
	// fmt.Printf("BenchmarkReadWithoutArray 1 %f s/op\n", time.Since(start).Seconds())

	start := time.Now()
	if err := benchmarkStringTyped(conn); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("BenchmarkString 1 %f s/op\n", time.Since(start).Seconds())
}
