// Copyright (c) 2026, The PulseTen Authors
// SPDX-License-Identifier: Apache-2.0

package pulseten

/*
#include <stdlib.h>

#include "shim.h"
*/
import "C"

import (
	"fmt"
	"time"
	"unsafe"
)

// Tag is a VARCHAR column with the tag kind.
type Tag struct {
	// Name is the column name, matched case-insensitively.
	Name string

	// Value is the tag value, UTF-8.
	Value string
}

// Field is a BOOLEAN, BIGINT, DOUBLE or VARCHAR column. Value is a bool;
// int, int8, int16, int32, int64, uint, uint8, uint16, uint32 or uint64;
// float32 or float64; or string. Unsigned inputs must fit a signed 64-bit
// integer.
type Field struct {
	// Name is the column name, matched case-insensitively.
	Name string

	// Value is the field value.
	Value any
}

// Point is a row of a table. Columns it does not name are NULL.
type Point struct {
	// Time is the point's instant in [1900-01-01, 2200-01-01) UTC,
	// stored with microsecond precision.
	Time time.Time

	// Tags are the point's tags; may be empty.
	Tags []Tag

	// Fields are the point's fields, at least one.
	Fields []Field
}

// inputValue is a Field.Value or a parameter converted for the C union.
type inputValue struct {
	// m_type is the type of the value.
	m_type C.pulseten_type_t

	// m_is_null marks a NULL parameter; the other members are then unused.
	m_is_null bool

	// m_integer holds a BOOLEAN as 0 or 1, a BIGINT, or a TIMESTAMP parameter
	// in microseconds.
	m_integer int64

	// m_double holds a DOUBLE.
	m_double float64

	// m_string holds a VARCHAR.
	m_string string
}

// convertValue converts the Go types that fields and parameters share. It
// returns false for another type, or an unsigned integer that is too large.
func convertValue(v any) (inputValue, bool) {
	switch x := v.(type) {
	case bool:
		if x {
			return inputValue{m_type: C.PULSETEN_TYPE_BOOLEAN, m_integer: 1}, true
		}

		return inputValue{m_type: C.PULSETEN_TYPE_BOOLEAN}, true

	case int:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case int8:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case int16:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case int32:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case int64:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: x}, true

	case uint:
		if uint64(x) > 1<<63-1 {
			break
		}

		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case uint8:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case uint16:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case uint32:
		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case uint64:
		if x > 1<<63-1 {
			break
		}

		return inputValue{m_type: C.PULSETEN_TYPE_BIGINT, m_integer: int64(x)}, true

	case float32:
		return inputValue{m_type: C.PULSETEN_TYPE_DOUBLE, m_double: float64(x)}, true

	case float64:
		return inputValue{m_type: C.PULSETEN_TYPE_DOUBLE, m_double: x}, true

	case string:
		return inputValue{m_type: C.PULSETEN_TYPE_VARCHAR, m_string: x}, true
	}

	return inputValue{}, false
}

// convertFieldValue converts a field value; p and f locate it for the error.
func convertFieldValue(v any, p, f int) (inputValue, error) {
	value, ok := convertValue(v)
	if !ok {
		return inputValue{}, &Error{
			Code: CodeInvalidArgument,
			Msg:  fmt.Sprintf("point %d field %d: unsupported value of type %T", p, f, v),
		}
	}

	return value, nil
}

// arena is one C allocation holding a whole batch, since cgo does not let C
// keep Go pointers inside C structs.
type arena struct {
	// m_base is the allocation.
	m_base unsafe.Pointer

	// m_used_bytes is the bytes handed out so far.
	m_used_bytes uintptr
}

// alignArena rounds a size up to the alignment of the C input types.
func alignArena(n uint64) uint64 {
	return (n + 7) &^ 7
}

// alloc hands out n bytes aligned for any C type.
func (a *arena) alloc(n uintptr) unsafe.Pointer {
	a.m_used_bytes = uintptr(alignArena(uint64(a.m_used_bytes)))
	p := unsafe.Add(a.m_base, a.m_used_bytes)
	a.m_used_bytes += n

	return p
}

// copyString copies s into the arena and returns its C pointer.
func (a *arena) copyString(s string) *C.char {
	if len(s) == 0 {
		return nil
	}

	p := a.alloc(uintptr(len(s)))
	copy(unsafe.Slice((*byte)(p), len(s)), s)

	return (*C.char)(p)
}

// storeValue fills a C value union. The union is raw bytes to Go: an int, an
// int64, a double, or a pointer and a length.
func (a *arena) storeValue(u unsafe.Pointer, v *inputValue) {
	switch v.m_type {
	case C.PULSETEN_TYPE_BOOLEAN:
		*(*C.int)(u) = C.int(v.m_integer)
	case C.PULSETEN_TYPE_BIGINT, C.PULSETEN_TYPE_TIMESTAMP:
		*(*C.int64_t)(u) = C.int64_t(v.m_integer)
	case C.PULSETEN_TYPE_DOUBLE:
		*(*C.double)(u) = C.double(v.m_double)
	case C.PULSETEN_TYPE_VARCHAR:
		*(**C.char)(u) = a.copyString(v.m_string)
		*(*C.size_t)(unsafe.Add(u, unsafe.Sizeof(uintptr(0)))) =
			C.size_t(len(v.m_string))
	}
}

// writeLayout describes the C allocation for a single Write.
type writeLayout struct {
	// m_bytes includes alignment for each allocation.
	m_bytes uintptr

	// m_names holds one C copy per distinct column name, filled by fillPoints.
	m_names map[string]*C.char

	// m_tags holds one C array per distinct Go tag slice.
	m_tags map[tagsKey]plannedTags
}

// fieldNameCache remembers the tag or field names last seen at each position.
// Points usually repeat their columns, so most names skip the map lookup.
type fieldNameCache struct {
	// m_names is the name last seen at each position.
	m_names []string

	// m_ptrs is the C copy of each name in m_names; nil while planning.
	m_ptrs []*C.char
}

// lookup returns the C name cached for name at position f.
func (c *fieldNameCache) lookup(f int, name string) (*C.char, bool) {
	if f < len(c.m_names) && c.m_names[f] == name {
		return c.m_ptrs[f], true
	}

	return nil, false
}

// store caches name and its C copy at position f.
// REQUIRES: f <= len(c.m_names)
func (c *fieldNameCache) store(f int, name string, ptr *C.char) {
	if f < len(c.m_names) {
		c.m_names[f], c.m_ptrs[f] = name, ptr

		return
	}

	c.m_names = append(c.m_names, name)
	c.m_ptrs = append(c.m_ptrs, ptr)
}

// plannedTags is the plan for one distinct tag slice: its value bytes and,
// once filled, its C array.
type plannedTags struct {
	// m_value_bytes counts toward the logical batch limit for every point.
	m_value_bytes uint64

	// m_array is set when the tags are first copied into the arena.
	m_array *C.pulseten_tag_t
}

// reserveName counts the space for a column name on its first use.
func (layout *writeLayout) reserveName(name string) uint64 {
	if _, ok := layout.m_names[name]; ok {
		return 0
	}
	layout.m_names[name] = nil

	return alignArena(uint64(len(name)))
}

// planTags returns the additional arena bytes and the logical tag value bytes
// for this row. The input slice must be nonempty.
func (layout *writeLayout) planTags(input []Tag, names *fieldNameCache) (uint64, uint64, error) {
	key := tagSliceKey(input)
	if tags, ok := layout.m_tags[key]; ok {
		return 0, tags.m_value_bytes, nil
	}
	bytes := alignArena(uint64(len(input)) * uint64(unsafe.Sizeof(C.pulseten_tag_t{})))
	var tags plannedTags
	for i, tag := range input {
		if len(tag.Name) > MaxNameBytes {
			return 0, 0, &Error{Code: CodeInvalidArgument, Msg: "tag name is too long"}
		}
		if len(tag.Value) > MaxStringBytes {
			return 0, 0, &Error{Code: CodeLimitExceeded, Msg: "tag value is too long"}
		}
		if _, cached := names.lookup(i, tag.Name); !cached {
			bytes += layout.reserveName(tag.Name)
			names.store(i, tag.Name, nil)
		}
		bytes += alignArena(uint64(len(tag.Value)))
		tags.m_value_bytes += uint64(len(tag.Value))
	}
	layout.m_tags[key] = tags
	return bytes, tags.m_value_bytes, nil
}

// planWrite validates the logical batch and sizes its shared C representation.
func planWrite(points []Point) (*writeLayout, error) {
	// The C counts are 32-bit; larger ones would wrap around before the
	// library could reject them.
	if len(points) > MaxPoints {
		return nil, &Error{
			Code: CodeLimitExceeded,
			Msg:  fmt.Sprintf("batch has more than %d points", MaxPoints),
		}
	}

	const maxBatchBytes = uint64(C.PULSETEN_MAX_BATCH_BYTES)
	var dataBytes uint64
	layout := &writeLayout{
		m_names: make(map[string]*C.char),
		m_tags:  make(map[tagsKey]plannedTags),
	}
	arenaBytes := alignArena(uint64(len(points)) * uint64(unsafe.Sizeof(C.pulseten_point_t{})))
	var names, tagNames fieldNameCache

	for p := range points {
		pt := &points[p]
		if len(pt.Tags) >= MaxColumns || len(pt.Fields) >= MaxColumns-len(pt.Tags) {
			return nil, &Error{Code: CodeLimitExceeded, Msg: fmt.Sprintf("point %d: too many tags and fields", p)}
		}

		dataBytes += 8 * uint64(1+len(pt.Tags)+len(pt.Fields))
		if len(pt.Tags) > 0 {
			extra, values, err := layout.planTags(pt.Tags, &tagNames)
			if err != nil {
				return nil, err
			}
			arenaBytes += extra
			dataBytes += values
		}

		arenaBytes += alignArena(uint64(len(pt.Fields)) * uint64(unsafe.Sizeof(C.pulseten_field_t{})))
		for f, field := range pt.Fields {
			if len(field.Name) > MaxNameBytes {
				return nil, &Error{Code: CodeInvalidArgument, Msg: "field name is too long"}
			}

			value, _ := field.Value.(string)
			if len(value) > MaxStringBytes {
				return nil, &Error{Code: CodeLimitExceeded, Msg: "field value is too long"}
			}

			dataBytes += uint64(len(value))
			// A cached name was reserved when it was cached.
			if _, cached := names.lookup(f, field.Name); !cached {
				arenaBytes += layout.reserveName(field.Name)
				names.store(f, field.Name, nil)
			}
			arenaBytes += alignArena(uint64(len(value)))
		}

		if dataBytes > maxBatchBytes {
			return nil, &Error{Code: CodeLimitExceeded, Msg: fmt.Sprintf("batch data exceeds %d bytes", maxBatchBytes)}
		}

		if arenaBytes > uint64(^uintptr(0)) {
			return nil, &Error{Code: CodeLimitExceeded, Msg: "C input allocation is too large"}
		}
	}

	// Keep malloc(0) from turning an empty batch into an allocation error.
	layout.m_bytes = uintptr(max(arenaBytes, 1))

	return layout, nil
}

// Write writes a batch of points to a table, creating the table and any new
// columns. The batch is accepted or rejected as a whole; once Write returns
// a nil error it is logged and visible to new queries. With WALSync enabled,
// it is also durable; the default does not wait for a WAL sync.
//
// Open Rows delay writes that add columns until Rows.Close. A nonzero
// Options.WriteLockTimeout bounds each table or namespace lock wait;
// ErrLockTimeout means nothing was logged and the write may safely be retried.
//
// Each batch is copied into C memory outside the Go heap. The DB keeps up to
// 16 MiB of it between writes for reuse and frees it on Close.
func (db *DB) Write(table string, points ...Point) error {
	layout, err := planWrite(points)
	if err != nil {
		return err
	}

	if len(table) > MaxNameBytes {
		return &Error{Code: CodeInvalidArgument, Msg: "table name is too long"}
	}

	ctable, err := checkedCString(table, "table name")
	if err != nil {
		return err
	}

	defer C.free(unsafe.Pointer(ctable))

	// Check the original instant before UnixMicro can overflow.
	minTime := time.UnixMicro(int64(C.PULSETEN_MIN_TIME_US))
	maxTime := time.UnixMicro(int64(C.PULSETEN_MAX_TIME_US))

	// Reject bad times and values before the C input is built, so that
	// filling it cannot fail.
	for p := range points {
		pt := &points[p]

		if pt.Time.Before(minTime) || !pt.Time.Before(maxTime) {
			return &Error{
				Code: CodeInvalidArgument,
				Msg:  fmt.Sprintf("point %d: time must be in [1900-01-01, 2200-01-01) UTC", p),
			}
		}

		for f := range pt.Fields {
			if _, err := convertFieldValue(pt.Fields[f].Value, p, f); err != nil {
				return err
			}
		}
	}

	return db.writeBatch(ctable, len(points), layout.m_bytes, func(a *arena) *C.pulseten_point_t {
		return a.fillPoints(points, layout)
	})
}

// writeBatch pins the DB and borrows its C arena until the native write returns.
func (db *DB) writeBatch(ctable *C.char, rows int, bytes uintptr, fill func(*arena) *C.pulseten_point_t) error {
	h, release, err := db.acquireHandle()
	if err != nil {
		return err
	}

	// Return the arena before release lets Close free the cached one.
	defer release()

	base, size := db.takeArena(bytes)
	if base == nil {
		return &Error{Code: CodeOutOfMemory}
	}

	defer db.putArena(base, size)

	a := arena{m_base: base}
	cpoints := fill(&a)

	var msg *C.char

	return toError(
		C.pt_go_write(h, ctable, cpoints, C.uint32_t(rows), &msg),
		msg)
}

// tagsKey identifies a caller's tag slice; within one Write the same slice
// holds the same tags.
type tagsKey struct {
	// m_first is the address of the first tag.
	m_first *Tag

	// m_count is the number of tags.
	m_count int
}

// tagSliceKey identifies a nonempty slice within this batch.
func tagSliceKey(tags []Tag) tagsKey {
	return tagsKey{m_first: &tags[0], m_count: len(tags)}
}

// copyTags materializes a nonempty tag slice and reuses it for later rows.
func (a *arena) copyTags(input []Tag, layout *writeLayout, names *fieldNameCache) *C.pulseten_tag_t {
	key := tagSliceKey(input)
	tags := layout.m_tags[key]
	if tags.m_array != nil {
		return tags.m_array
	}
	tags.m_array = (*C.pulseten_tag_t)(a.alloc(uintptr(len(input)) * unsafe.Sizeof(C.pulseten_tag_t{})))
	layout.m_tags[key] = tags
	ctags := unsafe.Slice(tags.m_array, len(input))
	for i, tag := range input {
		name, cached := names.lookup(i, tag.Name)
		if !cached {
			name = layout.m_names[tag.Name]
			names.store(i, tag.Name, name)
		}
		ctags[i] = C.pulseten_tag_t{
			m_name: name, m_name_length: C.size_t(len(tag.Name)),
			m_value: a.copyString(tag.Value), m_value_length: C.size_t(len(tag.Value)),
		}
	}
	return tags.m_array
}

// fillPoints materializes a freshly planned batch into the arena.
func (a *arena) fillPoints(points []Point, layout *writeLayout) *C.pulseten_point_t {
	if len(points) == 0 {
		return nil
	}

	cpoints := (*C.pulseten_point_t)(
		a.alloc(uintptr(len(points)) * unsafe.Sizeof(C.pulseten_point_t{})))
	cps := unsafe.Slice(cpoints, len(points))
	var names, tagNames fieldNameCache

	for name := range layout.m_names {
		layout.m_names[name] = a.copyString(name)
	}

	for p := range points {
		pt := &points[p]
		cp := &cps[p]

		cp.m_time_us = C.int64_t(pt.Time.UnixMicro())
		cp.m_tag_count = C.uint32_t(len(pt.Tags))
		cp.m_tags = nil
		cp.m_field_count = C.uint32_t(len(pt.Fields))
		cp.m_fields = nil

		if len(pt.Tags) > 0 {
			cp.m_tags = a.copyTags(pt.Tags, layout, &tagNames)
		}

		if len(pt.Fields) > 0 {
			cp.m_fields = (*C.pulseten_field_t)(
				a.alloc(uintptr(len(pt.Fields)) * unsafe.Sizeof(C.pulseten_field_t{})))
		}

		cfields := unsafe.Slice(cp.m_fields, len(pt.Fields))

		for f := range pt.Fields {
			cf := &cfields[f]

			// Validation already accepted the value.
			v, _ := convertValue(pt.Fields[f].Value)

			name := pt.Fields[f].Name
			cname, cached := names.lookup(f, name)
			if !cached {
				cname = layout.m_names[name]
				names.store(f, name, cname)
			}

			cf.m_name = cname
			cf.m_name_length = C.size_t(len(pt.Fields[f].Name))
			cf.m_type = v.m_type

			a.storeValue(unsafe.Pointer(&cf.m_value[0]), &v)
		}
	}

	return cpoints
}

// maxCachedArenaBytes bounds the arena a DB keeps between writes.
const maxCachedArenaBytes = 16 << 20

// takeArena returns at least n bytes of C memory and its size, reusing the
// cached arena when it is free and large enough; nil on out of memory.
func (db *DB) takeArena(n uintptr) (unsafe.Pointer, uintptr) {
	db.m_arena_mutex.Lock()
	if db.m_arena != nil && db.m_arena_bytes >= n {
		base, size := db.m_arena, db.m_arena_bytes
		db.m_arena, db.m_arena_bytes = nil, 0
		db.m_arena_mutex.Unlock()

		return base, size
	}
	db.m_arena_mutex.Unlock()

	return C.pt_go_malloc(C.size_t(n)), n
}

// putArena caches an arena for the next write, keeping the larger of it and
// the cached one, or frees it.
func (db *DB) putArena(base unsafe.Pointer, size uintptr) {
	db.m_arena_mutex.Lock()
	defer db.m_arena_mutex.Unlock()

	if size > maxCachedArenaBytes || (db.m_arena != nil && db.m_arena_bytes >= size) {
		C.free(base)

		return
	}

	if db.m_arena != nil {
		C.free(db.m_arena)
	}

	db.m_arena, db.m_arena_bytes = base, size
}

// freeArena frees the cached arena.
// REQUIRES: no write is in progress.
func (db *DB) freeArena() {
	db.m_arena_mutex.Lock()
	defer db.m_arena_mutex.Unlock()

	if db.m_arena != nil {
		C.free(db.m_arena)
		db.m_arena, db.m_arena_bytes = nil, 0
	}
}
