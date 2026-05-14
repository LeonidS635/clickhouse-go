package cmp

import (
	"testing"
)

// ==== Getters =======================

type getter interface {
	Get(row int)
}

type int64Getter struct{}

//go:noinline
func (int64Getter) Get(row int) {
	_ = benchData.int64s[row%columnN]
}

type timeGetter struct{}

//go:noinline
func (timeGetter) Get(row int) {
	_ = benchData.times[row%columnN]
}

type stringGetter struct{}

//go:noinline
func (stringGetter) Get(row int) {
	_ = benchData.strings[row%columnN]
}

// ==== Noinline call wrappers ========

//go:noinline
func callDirectInt64(g int64Getter, row int) {
	g.Get(row)
}

//go:noinline
func callDirectTime(g timeGetter, row int) {
	g.Get(row)
}

//go:noinline
func callDirectString(g stringGetter, row int) {
	g.Get(row)
}

//go:noinline
func callInterface(g getter, row int) {
	g.Get(row)
}

// ==== Benchmarks ====================

func BenchmarkDirectCall(b *testing.B) {
	b.ReportAllocs()

	var (
		int64GetterInstance  = int64Getter{}
		timeGetterInstance   = timeGetter{}
		stringGetterInstance = stringGetter{}
	)

	b.Run("int64", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callDirectInt64(int64GetterInstance, i)
		}
	})
	b.Run("time", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callDirectTime(timeGetterInstance, i)
		}
	})
	b.Run("string", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callDirectString(stringGetterInstance, i)
		}
	})
}

func BenchmarkInterfaceCall(b *testing.B) {
	b.ReportAllocs()

	var (
		int64GetterInstance  = int64Getter{}
		timeGetterInstance   = timeGetter{}
		stringGetterInstance = stringGetter{}
	)

	b.Run("int64", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callInterface(int64GetterInstance, i)
		}
	})
	b.Run("time", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callInterface(timeGetterInstance, i)
		}
	})
	b.Run("string", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			callInterface(stringGetterInstance, i)
		}
	})
}
