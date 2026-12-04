// Copyright (c) 2026, The PulseTen Authors
// SPDX-License-Identifier: Apache-2.0

package pulseten

/*
#include "pulseten.h"

#include <stdlib.h>
*/
import "C"

import "unsafe"

// Code is the status of a failed call, as pulseten_status_t.
type Code int

// The status codes; see pulseten.h for what each one means.
const (
	// CodeError is a SQL error, or a failure with no more specific code.
	CodeError Code = C.PULSETEN_ERROR

	// CodeInvalidArgument means a call or the rejected statement was refused
	// before it took effect. Earlier statements of a multi-statement Exec may
	// already have committed; a single Write batch is all or nothing.
	CodeInvalidArgument Code = C.PULSETEN_INVALID_ARGUMENT

	// CodeSchemaConflict means a write gives an existing column another kind
	// or type.
	CodeSchemaConflict Code = C.PULSETEN_SCHEMA_CONFLICT

	// CodeLimitExceeded means a size or count limit was exceeded.
	CodeLimitExceeded Code = C.PULSETEN_LIMIT_EXCEEDED

	// CodeOutOfMemory means a memory allocation failed.
	CodeOutOfMemory Code = C.PULSETEN_OUT_OF_MEMORY

	// CodeIOError means an operating system I/O call failed.
	CodeIOError Code = C.PULSETEN_IO_ERROR

	// CodeCorruption means stored data failed validation.
	CodeCorruption Code = C.PULSETEN_CORRUPTION

	// CodeLocked means another handle or process holds the directory lock.
	CodeLocked Code = C.PULSETEN_LOCKED

	// CodeFenced means an earlier failure stopped the handle; close it and
	// reopen.
	CodeFenced Code = C.PULSETEN_FENCED

	// CodeOutcomeUnknown means an operation may be partial or its durability
	// unconfirmed. Reopen failed handles to inspect. For DropDatabase, finish or
	// confirm removal before recreating the path; do not retry blindly.
	CodeOutcomeUnknown Code = C.PULSETEN_OUTCOME_UNKNOWN

	// CodeInterrupted means Rows.Interrupt stopped the query.
	CodeInterrupted Code = C.PULSETEN_INTERRUPTED

	// CodeLockTimeout means an operation timed out waiting for its table lock.
	CodeLockTimeout Code = C.PULSETEN_LOCK_TIMEOUT

	// CodeTableNotInitialized means a declared table has no columns yet.
	CodeTableNotInitialized Code = C.PULSETEN_TABLE_NOT_INITIALIZED
)

// String names the code, e.g. "INVALID_ARGUMENT".
func (c Code) String() string {
	return C.GoString(C.pulseten_status_name(C.pulseten_status_t(c)))
}

// Error is a failed call: its code and PulseTen's message.
type Error struct {
	// Code is the status of the call.
	Code Code

	// Msg is the message, possibly empty.
	Msg string
}

// Error formats the code and the message.
func (e *Error) Error() string {
	if e.Msg == "" {
		return "pulseten: " + e.Code.String()
	}

	return "pulseten: " + e.Code.String() + ": " + e.Msg
}

// Is matches another *Error with the same code, so that
// errors.Is(err, pulseten.ErrSchemaConflict) works whatever the message.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)

	return ok && t.Code == e.Code
}

// Errors to compare with errors.Is; only their codes matter.
var (
	// ErrInvalidArgument matches errors with CodeInvalidArgument.
	ErrInvalidArgument = &Error{Code: CodeInvalidArgument}

	// ErrSchemaConflict matches errors with CodeSchemaConflict.
	ErrSchemaConflict = &Error{Code: CodeSchemaConflict}

	// ErrLimitExceeded matches errors with CodeLimitExceeded.
	ErrLimitExceeded = &Error{Code: CodeLimitExceeded}

	// ErrLocked matches errors with CodeLocked.
	ErrLocked = &Error{Code: CodeLocked}

	// ErrFenced matches errors with CodeFenced.
	ErrFenced = &Error{Code: CodeFenced}

	// ErrOutcomeUnknown matches errors with CodeOutcomeUnknown.
	ErrOutcomeUnknown = &Error{Code: CodeOutcomeUnknown}

	// ErrInterrupted matches errors with CodeInterrupted.
	ErrInterrupted = &Error{Code: CodeInterrupted}

	// ErrLockTimeout matches an operation that exceeded its lock-wait deadline.
	ErrLockTimeout = &Error{Code: CodeLockTimeout}

	// ErrTableNotInitialized matches a table waiting for its first accepted write.
	ErrTableNotInitialized = &Error{Code: CodeTableNotInitialized}
)

// toError turns a status and the message copied by the shim into an error,
// and frees the message.
func toError(status C.pulseten_status_t, msg *C.char) error {
	if status == C.PULSETEN_OK {
		return nil
	}

	e := &Error{Code: Code(status)}

	if msg != nil {
		e.Msg = C.GoString(msg)
		C.free(unsafe.Pointer(msg))
	}

	return e
}
