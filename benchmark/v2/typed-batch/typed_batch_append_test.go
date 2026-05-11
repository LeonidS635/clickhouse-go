package main

import (
	"context"
	"log"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func BenchmarkTypedBatchAppend(b *testing.B) {
	type Row struct {
		Col1 uint64    `ch:"col1"`
		Col2 string    `ch:"col2"`
		Col3 []uint8   `ch:"col3"`
		Col4 time.Time `ch:"col4"`
	}

	conn := getConnection()
	b.ResetTimer()

	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark (col1, col2, col3, col4)")
	if err != nil {
		log.Fatal(err)
	}
	tb, err := clickhouse.NewTypedBatch[Row](batch)
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; i < b.N; i++ {
		err := tb.AppendOneRow(
			&Row{
				Col1: uint64(i),
				Col2: "Golang SQL database driver",
				Col3: []uint8{1, 2, 3, 4, 5, 6, 7, 8, 9},
				Col4: time.Now(),
			},
		)
		if err != nil {
			log.Fatal(err)
		}
	}
	if err := tb.Send(); err != nil {
		log.Fatal(err)
	}
}
