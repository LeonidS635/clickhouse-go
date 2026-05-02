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

	b.Run("type conversion", func(b *testing.B) {
		b.Run("int64 to UInt64", func(b *testing.B) {
			benchmarkPrimitiveWrite(b, "UInt64", func(i int) any {
				return int64(i)
			})
		})

		b.Run("uint32 to Int64", func(b *testing.B) {
			benchmarkPrimitiveWrite(b, "Int64", func(i int) any {
				return uint32(i)
			})
		})

		b.Run("float32 to Float64", func(b *testing.B) {
			benchmarkPrimitiveWrite(b, "Float64", func(i int) any {
				return float32(i)
			})
		})
	})
}

func BenchmarkWritePrimitivesFromPtr(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		var value uint64
		benchmarkPrimitiveWrite(b, "UInt64", func(i int) any {
			value = uint64(i)
			return &value
		})
	})

	b.Run("int64", func(b *testing.B) {
		var value int64
		benchmarkPrimitiveWrite(b, "Int64", func(i int) any {
			value = int64(i)
			return &value
		})
	})

	b.Run("float64", func(b *testing.B) {
		var value float64
		benchmarkPrimitiveWrite(b, "Float64", func(i int) any {
			value = float64(i) / 10
			return &value
		})
	})

	b.Run("bool", func(b *testing.B) {
		var value bool
		benchmarkPrimitiveWrite(b, "Bool", func(i int) any {
			value = i%2 == 0
			return &value
		})
	})

	b.Run("string", func(b *testing.B) {
		var value string
		benchmarkPrimitiveWrite(b, "String", func(i int) any {
			value = fmt.Sprintf("value_%d", i)
			return &value
		})
	})

	b.Run("date", func(b *testing.B) {
		var value time.Time
		benchmarkPrimitiveWrite(b, "Date", func(i int) any {
			value = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%365)
			return &value
		})
	})

	b.Run("datetime", func(b *testing.B) {
		var value time.Time
		benchmarkPrimitiveWrite(b, "DateTime", func(i int) any {
			value = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
			return &value
		})
	})

	b.Run("nullable_int64", func(b *testing.B) {
		var value int64
		benchmarkPrimitiveWrite(b, "Nullable(Int64)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			value = int64(i)
			return &value
		})
	})

	b.Run("nullable_string", func(b *testing.B) {
		var value string
		benchmarkPrimitiveWrite(b, "Nullable(String)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			value = fmt.Sprintf("value_%d", i)
			return &value
		})
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		var value time.Time
		benchmarkPrimitiveWrite(b, "Nullable(DateTime)", func(i int) any {
			if i%2 == 0 {
				return nil
			}
			value = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
			return &value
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
