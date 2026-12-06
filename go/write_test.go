// Copyright (c) 2026, The PulseTen Authors
// SPDX-License-Identifier: Apache-2.0

package pulseten

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

// TestWriteSharedTagsAndNames writes points that share one Tags slice with
// different lengths and reuse field names at other positions; every row keeps
// its own tags and fields.
func TestWriteSharedTagsAndNames(t *testing.T) {
	db, _ := openTestDB(t, nil)
	tags := []Tag{{"host", "a"}, {"dc", "x"}, {"rack", "r1"}}
	points := []Point{
		{Time: t0, Tags: tags[:3], Fields: []Field{{"f", "v0"}}},
		{Time: t0.Add(time.Second), Tags: tags[:1], Fields: []Field{{"g", "v1"}}},
		{Time: t0.Add(2 * time.Second), Tags: tags[:3], Fields: []Field{{"f", "v2"}}},
		{Time: t0.Add(3 * time.Second), Tags: tags[1:2], Fields: []Field{{"g", "v3"}, {"f", "v3f"}}},
		{Time: t0.Add(4 * time.Second), Tags: []Tag{{"host", "b"}}, Fields: []Field{{"f", "v4"}, {"g", "v4g"}}},
	}

	if err := db.Write("m", points...); err != nil {
		t.Fatal(err)
	}

	want := [][]any{
		{"a", "x", "r1", "v0", nil},
		{"a", nil, nil, nil, "v1"},
		{"a", "x", "r1", "v2", nil},
		{nil, "x", nil, "v3f", "v3"},
		{"b", nil, nil, "v4", "v4g"},
	}
	got := queryAll(t, db, "SELECT host, dc, rack, f, g FROM m ORDER BY time")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// TestWritePlanMatchesFill fills each batch shape into an arena of exactly
// the planned size; filling must use all of it but the final alignment.
func TestWritePlanMatchesFill(t *testing.T) {
	shared := []Tag{{"host", "a"}, {"dc", "x"}, {"rack", ""}}
	fields := []Field{{"v", int64(1)}, {"s", "text"}}
	shapes := map[string][]Point{
		"empty": nil,
		"no tags": {
			{Time: t0, Fields: []Field{{"v", 1.5}}},
			{Time: t0, Fields: []Field{{"v", true}, {"w", ""}}},
		},
		"shared tag slices": {
			{Time: t0, Tags: shared[:3], Fields: fields},
			{Time: t0, Tags: shared[:1], Fields: fields[:1]},
			{Time: t0, Tags: shared[:3], Fields: fields},
			{Time: t0, Tags: shared[1:2], Fields: fields[1:]},
		},
		"reordered names": {
			{Time: t0, Tags: []Tag{{"host", "a"}, {"dc", "x"}}, Fields: []Field{{"a", "1"}, {"b", int64(2)}}},
			{Time: t0, Tags: []Tag{{"dc", "y"}, {"host", "b"}}, Fields: []Field{{"b", int64(3)}, {"a", "4"}}},
			{Time: t0, Tags: []Tag{{"dc", "y"}}, Fields: []Field{{"b", int64(5)}, {"a", "6"}, {"c", 7.0}}},
			{Time: t0, Fields: []Field{{"a", "8"}}},
			{Time: t0, Tags: []Tag{{"v", "tag"}}, Fields: []Field{{"host", "field"}}},
		},
	}

	for name, points := range shapes {
		var db DB
		layout, err := planWrite(points)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}

		base, size := db.takeArena(layout.m_bytes)
		if base == nil {
			t.Fatalf("%s: out of memory", name)
		}
		a := arena{m_base: base}
		a.fillPoints(points, layout)
		db.putArena(base, size)
		db.freeArena()

		if a.m_used_bytes > layout.m_bytes || layout.m_bytes-a.m_used_bytes >= 8 {
			t.Errorf("%s: planned %d bytes, filled %d", name, layout.m_bytes, a.m_used_bytes)
		}
	}
}

// TestWriteArenaCache checks reuse and the maximum retained allocation.
func TestWriteArenaCache(t *testing.T) {
	var db DB
	t.Cleanup(db.freeArena)

	cached, size := db.takeArena(maxCachedArenaBytes)
	if cached == nil {
		t.Fatal("could not allocate cacheable arena")
	}
	db.putArena(cached, size)

	reused, reusedSize := db.takeArena(1)
	if reused == nil {
		t.Fatal("could not take cached arena")
	}
	if reused != cached || reusedSize != size {
		t.Error("smaller request did not reuse the cached allocation")
	}
	db.putArena(reused, reusedSize)

	oversized, oversizedSize := db.takeArena(maxCachedArenaBytes + 1)
	if oversized == nil {
		t.Fatal("could not allocate oversized arena")
	}
	db.putArena(oversized, oversizedSize)
	if db.m_arena != cached || db.m_arena_bytes != size {
		t.Fatal("returning an oversized arena displaced the cached allocation")
	}
}

// TestWriteArenaReuse writes a small batch after a large one, so it reuses
// the larger cached arena, then a batch whose arena exceeds the cache limit;
// no row picks up stale data from an earlier batch.
func TestWriteArenaReuse(t *testing.T) {
	db, _ := openTestDB(t, nil)
	// batch builds n points with a padded string field v and k integer fields.
	batch := func(start, n int, host string, pad, k int) []Point {
		points := make([]Point, n)
		for i := range points {
			fields := []Field{{"v", fmt.Sprintf("%s-%d", host, start+i) + strings.Repeat(".", pad)}}
			for j := 0; j < k; j++ {
				fields = append(fields, Field{fmt.Sprintf("k%d", j), int64(start + i)})
			}

			points[i] = Point{
				Time:   t0.Add(time.Duration(start+i) * time.Millisecond),
				Tags:   []Tag{{"host", host}},
				Fields: fields,
			}
		}

		return points
	}

	batches := [][]Point{batch(0, 2000, "large", 2000, 0), batch(2000, 1, "small", 0, 0),
		batch(2001, 10000, "huge", 0, 42), batch(12001, 2, "last", 0, 0)}

	// The huge batch's arena must exceed the cache limit; the large one must not.
	large, err := planWrite(batches[0])
	if err != nil {
		t.Fatal(err)
	}
	huge, err := planWrite(batches[2])
	if err != nil {
		t.Fatal(err)
	}
	if large.m_bytes > maxCachedArenaBytes || huge.m_bytes <= maxCachedArenaBytes {
		t.Fatalf("arena sizes %d and %d do not straddle %d", large.m_bytes, huge.m_bytes, maxCachedArenaBytes)
	}

	for _, points := range batches {
		if err := db.Write("m", points...); err != nil {
			t.Fatal(err)
		}
	}

	got := queryAll(t, db, "SELECT host, v, k29 FROM m ORDER BY time")
	if len(got) != 12003 {
		t.Fatalf("got %d rows, want 12003", len(got))
	}

	i := 0
	for _, points := range batches {
		for _, p := range points {
			var k any
			if len(p.Fields) > 1 {
				k = p.Fields[30].Value
			}

			row := []any{p.Tags[0].Value, p.Fields[0].Value, k}
			if !reflect.DeepEqual(got[i], row) {
				t.Fatalf("row %d: got %v, want %v", i, got[i], row)
			}

			i++
		}
	}
}

// TestWriteSharedArenaSize checks physical allocation and logical batch limits
// when many points reference the same tag array and field name.
func TestWriteSharedArenaSize(t *testing.T) {
	db, _ := openTestDB(t, nil)
	tags := make([]Tag, 12)
	for i := range tags {
		tags[i] = Tag{fmt.Sprintf("t%02d%s", i, strings.Repeat("x", 125)), "a"}
	}
	fields := []Field{{"v", int64(42)}}
	points := make([]Point, 32768)
	for i := range points {
		points[i] = Point{Time: t0, Tags: tags, Fields: fields}
	}
	if err := db.Write("metrics", points...); err != nil {
		t.Fatal(err)
	}
	if db.m_arena == nil {
		t.Fatal("shared batch did not fit the arena cache")
	}
	a := arena{m_base: db.m_arena}
	layout, err := planWrite(points)
	if err != nil {
		t.Fatal(err)
	}
	a.fillPoints(points, layout)
	if db.m_arena_bytes < a.m_used_bytes || db.m_arena_bytes-a.m_used_bytes >= 8 {
		t.Fatalf("allocated %d bytes for %d bytes of C input", db.m_arena_bytes, a.m_used_bytes)
	}
	t.Logf("allocated %d bytes for %d bytes of C input", db.m_arena_bytes, a.m_used_bytes)

	tags[0].Value = strings.Repeat("v", 256)
	if _, err := planWrite(points); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("oversized logical batch with shared tags: got %v", err)
	}
}
