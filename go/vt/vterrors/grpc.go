/*
Copyright 2019 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package vterrors

import (
	"errors"
	"fmt"
	"io"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	vtrpcpb "vitess.io/vitess/go/vt/proto/vtrpc"
)

// This file contains functions to convert errors to and from gRPC codes.
// Use these methods to return an error through gRPC and still
// retain its code.

// truncateError shortens errors because gRPC has a size restriction on them.
func truncateError(err error) string {
	// For more details see: https://github.com/grpc/grpc-go/issues/443
	// The gRPC spec says "Clients may limit the size of Response-Headers,
	// Trailers, and Trailers-Only, with a default of 8 KiB each suggested."
	// Therefore, we assume 8 KiB minus some headroom.
	GRPCErrorLimit := 8*1024 - 512
	if len(err.Error()) <= GRPCErrorLimit {
		return err.Error()
	}
	truncateInfo := "[...] [remainder of the error is truncated because gRPC has a size limit on errors.]"
	truncatedErr := err.Error()[:GRPCErrorLimit]
	return fmt.Sprintf("%v %v", truncatedErr, truncateInfo)
}

const (
	loadShedDomain = "vitess.io"
	loadShedReason = "LOAD_SHED"
)

type loadShedError struct{ error }

func (e *loadShedError) Unwrap() error { return e.error }
func (e *loadShedError) Cause() error  { return e.error }

// MarkLoadShed marks an error from load shedding before query execution.
func MarkLoadShed(err error) error {
	return &loadShedError{err}
}

// IsLoadShed reports whether an error is marked as pre-execution load shedding.
func IsLoadShed(err error) bool {
	for ; err != nil; err = Cause(err) {
		if _, ok := errors.AsType[*loadShedError](err); ok {
			return true
		}
	}
	return false
}

// ToGRPC returns an error as a gRPC error, with the appropriate error code.
func ToGRPC(err error) error {
	if err == nil {
		return nil
	}
	s := status.New(codes.Code(Code(err)), truncateError(err))
	if s.Code() == codes.ResourceExhausted && IsLoadShed(err) {
		if marked, err := s.WithDetails(&errdetails.ErrorInfo{Domain: loadShedDomain, Reason: loadShedReason}); err == nil {
			s = marked
		}
	}
	return s.Err()
}

// FromGRPC returns a gRPC error as a vtError, translating between error codes.
// However, there are a few errors which are not translated and passed as they
// are. For example, io.EOF since our code base checks for this error to find
// out that a stream has finished.
func FromGRPC(err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	s := status.Convert(err)
	converted := New(vtrpcpb.Code(s.Code()), err.Error())
	if s.Code() != codes.ResourceExhausted {
		return converted
	}
	for _, detail := range s.Details() {
		info, _ := detail.(*errdetails.ErrorInfo)
		if info.GetDomain() == loadShedDomain && info.GetReason() == loadShedReason {
			return MarkLoadShed(converted)
		}
	}
	return converted
}
