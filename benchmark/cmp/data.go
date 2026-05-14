package cmp

import (
	"fmt"
	"time"
)

const columnN = 100_000

var benchData struct {
	int64s  []int64
	times   []time.Time
	strings []string
}

func init() {
	benchData.int64s = make([]int64, columnN)
	benchData.times = make([]time.Time, columnN)
	benchData.strings = make([]string, columnN)

	for i := 0; i < columnN; i++ {
		benchData.int64s[i] = int64(i)
		benchData.times[i] = time.Unix(int64(i), 0)
		benchData.strings[i] = fmt.Sprintf("value_%d", i)
	}
}
