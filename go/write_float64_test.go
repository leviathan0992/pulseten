// Copyright (c) 2026, The PulseTen Authors
// SPDX-License-Identifier: Apache-2.0

package pulseten

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
)

// The second write reuses both the caller's slices and the database arena.
func TestWriteFloat64(t *testing.T) {
	db, dir := openTestDB(t, nil)
	host := []Tag{{"host", "a"}, {"rack", "west"}}
	t1 := t0.UnixMicro()
	b := Float64Batch{
		TimeMicros: []int64{t1, t1 + 1, t1 + 2},
		FieldNames: []string{"load", "idle"},
		Values:     []float64{1, 11, 2, 22, 3, 33},
		Tags:       [][]Tag{host, host[:1], host},
	}
	if err := db.WriteFloat64("cpu", b); err != nil {
		t.Fatal(err)
	}
	b.FieldNames[0] = "busy"
	b.Values[0] = 4
	b.TimeMicros[0] = t1 + 3
	b.TimeMicros = b.TimeMicros[:1]
	b.Values = b.Values[:2]
	b.Tags = nil
	if err := db.WriteFloat64("cpu", b); err != nil {
		t.Fatal(err)
	}
	want := [][]any{
		{t1, "a", "west", 1.0, 11.0, nil},
		{t1 + 1, "a", nil, 2.0, 22.0, nil},
		{t1 + 2, "a", "west", 3.0, 33.0, nil},
		{t1 + 3, nil, nil, nil, 11.0, 4.0},
	}
	const query = "SELECT epoch_us(time), host, rack, load, idle, busy FROM cpu ORDER BY time"
	checkRows := func(db *DB) {
		t.Helper()
		if got := queryAll(t, db, query); !reflect.DeepEqual(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	checkRows(db)
	db.Close()
	if err := db.WriteFloat64("cpu", b); !errors.Is(err, errClosed) {
		t.Fatalf("write after close: %v", err)
	}
	reopened, err := Open(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	checkRows(reopened)
}

func TestWriteFloat64RejectsWholeBatch(t *testing.T) {
	db, _ := openTestDB(t, nil)
	base := func() Float64Batch {
		return Float64Batch{TimeMicros: []int64{t0.UnixMicro(), t0.UnixMicro() + 1}, FieldNames: []string{"v"}, Values: []float64{1, 2}}
	}
	if err := db.WriteFloat64("cpu", base()); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		change func(*Float64Batch)
		target error
	}{
		{"empty", func(b *Float64Batch) { *b = Float64Batch{} }, ErrInvalidArgument},
		{"field count", func(b *Float64Batch) { b.FieldNames = nil }, ErrInvalidArgument},
		{"values", func(b *Float64Batch) { b.Values = b.Values[:1] }, ErrInvalidArgument},
		{"tags", func(b *Float64Batch) { b.Tags = [][]Tag{nil} }, ErrInvalidArgument},
		{"name", func(b *Float64Batch) { b.FieldNames[0] = strings.Repeat("v", MaxNameBytes+1) }, ErrInvalidArgument},
		{"duplicate", func(b *Float64Batch) { b.FieldNames = []string{"v", "V"}; b.Values = []float64{1, 2, 3, 4} }, ErrInvalidArgument},
		{"schema", func(b *Float64Batch) { b.Tags = [][]Tag{nil, {{"v", "x"}}} }, ErrSchemaConflict},
		{"nonfinite", func(b *Float64Batch) { b.Values[1] = math.Inf(1) }, ErrInvalidArgument},
		{"timestamp", func(b *Float64Batch) { b.TimeMicros[1] = math.MaxInt64 }, ErrInvalidArgument},
		{"too many rows", func(b *Float64Batch) { b.TimeMicros = make([]int64, MaxPoints+1) }, ErrLimitExceeded},
		{"too many columns", func(b *Float64Batch) { b.Tags = [][]Tag{nil, make([]Tag, MaxColumns-1)} }, ErrLimitExceeded},
		{"logical bytes", func(b *Float64Batch) {
			tag := []Tag{{"host", strings.Repeat("a", 1024)}}
			b.TimeMicros = make([]int64, 10000)
			b.Values = make([]float64, 10000)
			b.Tags = make([][]Tag, 10000)
			for i := range b.Tags {
				b.Tags[i] = tag
			}
		}, ErrLimitExceeded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := base()
			tc.change(&b)
			err := db.WriteFloat64("cpu", b)
			if !errors.Is(err, tc.target) {
				t.Fatalf("WriteFloat64 returned %v, expected rejection (%v)", err, tc.target)
			}
		})
	}
	if got := queryAll(t, db, "SELECT count(*) FROM cpu"); !reflect.DeepEqual(got, [][]any{{int64(2)}}) {
		t.Fatalf("partial publication: %v", got)
	}
}

func TestWriteFloat64Concurrent(t *testing.T) {
	db, _ := openTestDB(t, nil)
	batch := Float64Batch{TimeMicros: []int64{t0.UnixMicro()}, FieldNames: []string{"v"}, Values: []float64{1}}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tags := []Tag{{"host", fmt.Sprint(i)}}
			b := batch
			b.Tags = [][]Tag{tags}
			for j := 0; j < 8; j++ {
				if err := db.WriteFloat64("m", b); err != nil {
					t.Error(err)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	if got := queryAll(t, db, "SELECT count(*) FROM m"); !reflect.DeepEqual(got, [][]any{{int64(32)}}) {
		t.Fatalf("got %v", got)
	}
}
