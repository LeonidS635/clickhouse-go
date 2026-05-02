package main

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/typed-field-column/fields"
)

func BenchmarkWritePrimitivesTyped(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "UInt64", func(i int) fields.AppendField {
			return fields.UInt64.From(uint64(i))
		})
	})

	b.Run("int64", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Int64", func(i int) fields.AppendField {
			return fields.Int64.From(int64(i))
		})
	})

	b.Run("float64", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Float64", func(i int) fields.AppendField {
			return fields.Float64.From(float64(i) / 10)
		})
	})

	b.Run("bool", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Bool", func(i int) fields.AppendField {
			return fields.Bool.From(i%2 == 0)
		})
	})

	b.Run("string", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "String", func(i int) fields.AppendField {
			return fields.String.From(fmt.Sprintf("value_%d", i))
		})
	})

	b.Run("date", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Date", func(i int) fields.AppendField {
			value := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%365)
			return fields.Time.From(value)
		})
	})

	b.Run("datetime", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "DateTime", func(i int) fields.AppendField {
			value := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
			return fields.Time.From(value)
		})
	})

	b.Run("nullable_int64", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Nullable(Int64)", func(i int) fields.AppendField {
			if i%2 == 0 {
				return fields.SQLNullInt64.From(sql.NullInt64{})
			}
			return fields.SQLNullInt64.From(sql.NullInt64{Int64: int64(i), Valid: true})
		})
	})

	b.Run("nullable_string", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Nullable(String)", func(i int) fields.AppendField {
			if i%2 == 0 {
				return fields.SQLNullString.From(sql.NullString{})
			}
			return fields.SQLNullString.From(sql.NullString{String: fmt.Sprintf("value_%d", i), Valid: true})
		})
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		benchmarkPrimitiveWriteTyped(b, "Nullable(DateTime)", func(i int) fields.AppendField {
			if i%2 == 0 {
				return fields.SQLNullTime.From(sql.NullTime{})
			}
			value := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
			return fields.SQLNullTime.From(sql.NullTime{Time: value, Valid: true})
		})
	})

	b.Run("type conversion", func(b *testing.B) {
		b.Run("int64 to UInt64", func(b *testing.B) {
			benchmarkPrimitiveWriteTyped(b, "UInt64", func(i int) fields.AppendField {
				return fields.Int64.From(int64(i))
			})
		})

		b.Run("uint32 to Int64", func(b *testing.B) {
			benchmarkPrimitiveWriteTyped(b, "Int64", func(i int) fields.AppendField {
				return fields.UInt32.From(uint32(i))
			})
		})

		b.Run("float32 to Float64", func(b *testing.B) {
			benchmarkPrimitiveWriteTyped(b, "Float64", func(i int) fields.AppendField {
				return fields.Float32.From(float32(i))
			})
		})
	})
}

func BenchmarkWritePrimitivesTypedFromPtr(b *testing.B) {
	b.Run("uint64", func(b *testing.B) {
		var value uint64
		benchmarkPrimitiveWriteTyped(b, "UInt64", func(i int) fields.AppendField {
			value = uint64(i)
			return fields.UInt64.FromPtr(&value)
		})
	})

	b.Run("int64", func(b *testing.B) {
		var value int64
		benchmarkPrimitiveWriteTyped(b, "Int64", func(i int) fields.AppendField {
			value = int64(i)
			return fields.Int64.FromPtr(&value)
		})
	})

	b.Run("float64", func(b *testing.B) {
		var value float64
		benchmarkPrimitiveWriteTyped(b, "Float64", func(i int) fields.AppendField {
			value = float64(i) / 10
			return fields.Float64.FromPtr(&value)
		})
	})

	b.Run("bool", func(b *testing.B) {
		var value bool
		benchmarkPrimitiveWriteTyped(b, "Bool", func(i int) fields.AppendField {
			value = i%2 == 0
			return fields.Bool.FromPtr(&value)
		})
	})

	b.Run("string", func(b *testing.B) {
		var value string
		benchmarkPrimitiveWriteTyped(b, "String", func(i int) fields.AppendField {
			value = fmt.Sprintf("value_%d", i)
			return fields.String.FromPtr(&value)
		})
	})

	b.Run("date", func(b *testing.B) {
		var value time.Time
		benchmarkPrimitiveWriteTyped(b, "Date", func(i int) fields.AppendField {
			value = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i%365)
			return fields.Time.FromPtr(&value)
		})
	})

	b.Run("datetime", func(b *testing.B) {
		var value time.Time
		benchmarkPrimitiveWriteTyped(b, "DateTime", func(i int) fields.AppendField {
			value = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second)
			return fields.Time.FromPtr(&value)
		})
	})

	b.Run("nullable_int64", func(b *testing.B) {
		var value sql.NullInt64
		benchmarkPrimitiveWriteTyped(b, "Nullable(Int64)", func(i int) fields.AppendField {
			if i%2 == 0 {
				value = sql.NullInt64{}
			} else {
				value = sql.NullInt64{Int64: int64(i), Valid: true}
			}
			return fields.SQLNullInt64.FromPtr(&value)
		})
	})

	b.Run("nullable_string", func(b *testing.B) {
		var value sql.NullString
		benchmarkPrimitiveWriteTyped(b, "Nullable(String)", func(i int) fields.AppendField {
			if i%2 == 0 {
				value = sql.NullString{}
			} else {
				value = sql.NullString{String: fmt.Sprintf("value_%d", i), Valid: true}
			}
			return fields.SQLNullString.FromPtr(&value)
		})
	})

	b.Run("nullable_datetime", func(b *testing.B) {
		var value sql.NullTime
		benchmarkPrimitiveWriteTyped(b, "Nullable(DateTime)", func(i int) fields.AppendField {
			if i%2 == 0 {
				value = sql.NullTime{}
			} else {
				value = sql.NullTime{Time: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i%86400) * time.Second), Valid: true}
			}
			return fields.SQLNullTime.FromPtr(&value)
		})
	})
}

func benchmarkPrimitiveWriteTyped(b *testing.B, columnType string, valueFunc func(i int) fields.AppendField) {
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
		if err := batch.TypedAppend(valueFunc(i)); err != nil {
			b.Fatal(err)
		}
	}

	if err := batch.Send(); err != nil {
		b.Fatal(err)
	}
}
