package cmp

import (
	"testing"
	"time"
)

// ==== Scan ==========================

//go:noinline
func scanInt64(dest any, row int) (bool, error) {
	value := benchData.int64s[row%columnN]
	switch v := dest.(type) {
	case *int64:
		*v = value
		return true, nil
	case **int64:
		*v = new(int64)
		**v = value
		return true, nil
	default:
		return false, nil
	}
}

//go:noinline
func scanTime(dest any, row int) (bool, error) {
	value := benchData.times[row%columnN]
	switch v := dest.(type) {
	case *time.Time:
		*v = value
		return true, nil
	case **time.Time:
		*v = new(time.Time)
		**v = value
		return true, nil
	default:
		return false, nil
	}
}

//go:noinline
func scanString(dest any, row int) (bool, error) {
	value := benchData.strings[row%columnN]
	switch v := dest.(type) {
	case *string:
		*v = value
		return true, nil
	case **string:
		*v = new(string)
		**v = value
		return true, nil
	default:
		return false, nil
	}
}

// ==== Typed Scan ====================

type valuer[V any] = func(row int) V

//go:noinline
func valuerInt64(row int) int64 {
	return benchData.int64s[row%columnN]
}

//go:noinline
func valuerTime(row int) time.Time {
	return benchData.times[row%columnN]
}

//go:noinline
func valuerString(row int) string {
	return benchData.strings[row%columnN]
}

//go:noinline
func scanTyped[V int64 | time.Time | string](valuer valuer[V], dest any, row int) (bool, error) {
	value := valuer(row)
	switch v := dest.(type) {
	case *V:
		*v = value
		return true, nil
	case **V:
		*v = new(V)
		**v = value
		return true, nil
	default:
		return false, nil
	}
}

// ==== Benchmarks ====================

func BenchmarkScan(b *testing.B) {
	b.ReportAllocs()

	b.Run("int64", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest int64
			_, _ = scanInt64(&dest, i)
		}
	})
	b.Run("time", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest time.Time
			_, _ = scanTime(&dest, i)
		}
	})
	b.Run("string", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest string
			_, _ = scanString(&dest, i)
		}
	})
}

func BenchmarkScanTyped(b *testing.B) {
	b.ReportAllocs()

	b.Run("int64", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest int64
			_, _ = scanTyped(valuerInt64, &dest, i)
		}
	})
	b.Run("time", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest time.Time
			_, _ = scanTyped(valuerTime, &dest, i)
		}
	})
	b.Run("string", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			var dest string
			_, _ = scanTyped(valuerString, &dest, i)
		}
	})
}
