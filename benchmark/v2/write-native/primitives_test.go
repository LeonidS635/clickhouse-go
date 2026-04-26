package main

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func BenchmarkWritePrimitives(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "UInt64", func(i int) any {
			return uint64(i)
		})
	})

	b.Run("int64", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Int64", func(i int) any {
			return int64(i)
		})
	})

	b.Run("float64", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Float64", func(i int) any {
			return float64(i) / 10
		})
	})

	b.Run("bool", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Bool", func(i int) any {
			return i%2 == 0
		})
	})

	b.Run("string", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "String", func(i int) any {
			return fmt.Sprintf("value_%d", i)
		})
	})

	b.Run("date", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Date", func(i int) any {
			return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%365)
		})
	})

	b.Run("datetime", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "DateTime", func(i int) any {
			return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
		})
	})

	b.Run("nullable_int64", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Nullable(Int64)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			return int64(i)
		})
	})

	b.Run("nullable_string", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Nullable(String)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			return fmt.Sprintf("value_%d", i)
		})
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		benchmarkPrimitiveWrite(b, "Nullable(DateTime)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
		})
	})
}

func benchmarkPrimitiveWrite(b *testing.B, columnType string, valueFunc func(i int) any) {
	conn := getConnection()

	if err := conn.Exec(context.Background(), "DROP TABLE IF EXISTS benchmark"); err != nil {
		b.Fatal(err)
	}

	ddl := fmt.Sprintf("CREATE TABLE benchmark (Col1 %s) Engine Null", columnType)
	if err := conn.Exec(context.Background(), ddl); err != nil {
		b.Fatal(err)
	}

	batch, err := conn.PrepareBatch(context.Background(), "INSERT INTO benchmark")
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := batch.Append(valueFunc(i)); err != nil {
			b.Fatal(err)
		}
	}

	if err := batch.Send(); err != nil {
		b.Fatal(err)
	}
}
