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
	"unsafe"
)

// Float64Batch holds dense rows that share the same DOUBLE fields.
type Float64Batch struct {
	// FieldNames gives the field order for every row.
	FieldNames []string
	// TimeMicros contains one Unix timestamp in microseconds per row.
	TimeMicros []int64
	// Values contains one value per field per row, in row-major order.
	Values []float64
	// Tags is optional. When present, Tags[i] is the tag slice for row i.
	// Rows with identical tags may share the same slice.
	Tags [][]Tag
}

// WriteFloat64 writes the entire batch with the same schema inference,
// atomicity and durability as Write. Callers can reuse the input after return.
func (db *DB) WriteFloat64(table string, batch Float64Batch) error {
	rows, width := len(batch.TimeMicros), len(batch.FieldNames)
	if rows == 0 || width == 0 {
		return &Error{Code: CodeInvalidArgument, Msg: "a float64 batch needs at least one row and one field"}
	}
	if rows > MaxPoints || width >= MaxColumns {
		return &Error{Code: CodeLimitExceeded, Msg: "too many rows or fields in float64 batch"}
	}
	if len(batch.Values) != rows*width || (len(batch.Tags) != 0 && len(batch.Tags) != rows) {
		return &Error{Code: CodeInvalidArgument, Msg: "float64 batch dimensions do not match"}
	}
	if len(table) > MaxNameBytes {
		return &Error{Code: CodeInvalidArgument, Msg: "table name is too long"}
	}
	ctable, err := checkedCString(table, "table name")
	if err != nil {
		return err
	}
	defer C.free(unsafe.Pointer(ctable))

	layout := writeLayout{m_names: make(map[string]*C.char), m_tags: make(map[tagsKey]plannedTags)}
	arenaBytes := alignArena(uint64(rows) * uint64(unsafe.Sizeof(C.pulseten_point_t{})))
	arenaBytes += alignArena(uint64(len(batch.Values)) * uint64(unsafe.Sizeof(C.pulseten_field_t{})))
	for _, name := range batch.FieldNames {
		if len(name) > MaxNameBytes {
			return &Error{Code: CodeInvalidArgument, Msg: "field name is too long"}
		}
		arenaBytes += layout.reserveName(name)
	}

	dataBytes := uint64(rows*(width+1)) * 8
	var names fieldNameCache
	for i, tags := range batch.Tags {
		if len(tags) >= MaxColumns-width {
			return &Error{Code: CodeLimitExceeded, Msg: fmt.Sprintf("point %d: too many tags and fields", i)}
		}
		if len(tags) > 0 {
			extra, values, err := layout.planTags(tags, &names)
			if err != nil {
				return err
			}
			arenaBytes += extra
			dataBytes += uint64(len(tags))*8 + values
		}
		if dataBytes > C.PULSETEN_MAX_BATCH_BYTES {
			break
		}
	}
	if dataBytes > C.PULSETEN_MAX_BATCH_BYTES {
		return &Error{Code: CodeLimitExceeded, Msg: fmt.Sprintf("batch data exceeds %d bytes", uint64(C.PULSETEN_MAX_BATCH_BYTES))}
	}
	if arenaBytes > uint64(^uintptr(0)) {
		return &Error{Code: CodeLimitExceeded, Msg: "C input allocation is too large"}
	}
	return db.writeBatch(ctable, rows, uintptr(arenaBytes), func(a *arena) *C.pulseten_point_t {
		return batch.fill(a, &layout)
	})
}

// fill expands the fixed field layout into the native write API's row views.
func (batch *Float64Batch) fill(a *arena, layout *writeLayout) *C.pulseten_point_t {
	rows, width := len(batch.TimeMicros), len(batch.FieldNames)
	points := (*C.pulseten_point_t)(a.alloc(uintptr(rows) * unsafe.Sizeof(C.pulseten_point_t{})))
	cps := unsafe.Slice(points, rows)
	fieldData := a.alloc(uintptr(len(batch.Values)) * unsafe.Sizeof(C.pulseten_field_t{}))
	fields := unsafe.Slice((*C.pulseten_field_t)(fieldData), len(batch.Values))
	for name := range layout.m_names {
		layout.m_names[name] = a.copyString(name)
	}
	var template [MaxColumns]C.pulseten_field_t
	for j, name := range batch.FieldNames {
		template[j].m_name = layout.m_names[name]
		template[j].m_name_length = C.size_t(len(name))
		template[j].m_type = C.PULSETEN_TYPE_DOUBLE
	}
	var tagNames fieldNameCache
	for i, t := range batch.TimeMicros {
		row := fields[i*width : (i+1)*width]
		values := batch.Values[i*width : (i+1)*width]
		copy(row, template[:width])
		for j, v := range values {
			*(*float64)(unsafe.Pointer(&row[j].m_value[0])) = v
		}
		cp := &cps[i]
		*cp = C.pulseten_point_t{m_time_us: C.int64_t(t), m_field_count: C.uint32_t(width), m_fields: &row[0]}
		if len(batch.Tags) > 0 && len(batch.Tags[i]) > 0 {
			cp.m_tag_count = C.uint32_t(len(batch.Tags[i]))
			cp.m_tags = a.copyTags(batch.Tags[i], layout, &tagNames)
		}
	}
	return points
}
