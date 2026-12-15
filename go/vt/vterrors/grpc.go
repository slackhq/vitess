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
	snakeReadShedDomain = "vitess.io"
	snakeReadShedReason = "SNAKE_READ_SHED"
)

type snakeReadShedError struct{ error }

func (e *snakeReadShedError) Unwrap() error { return e.error }
func (e *snakeReadShedError) Cause() error  { return e.error }

// MarkSnakeReadShed marks a read rejected by Snake before execution.
func MarkSnakeReadShed(err error) error {
	return &snakeReadShedError{err}
}

// IsSnakeReadShed reports whether an error is a marked Snake read rejection.
func IsSnakeReadShed(err error) bool {
	for cause := err; cause != nil; cause = Cause(cause) {
		var shed *snakeReadShedError
		if errors.As(cause, &shed) {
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
	if s.Code() == codes.ResourceExhausted && IsSnakeReadShed(err) {
		if marked, detailErr := s.WithDetails(&errdetails.ErrorInfo{Domain: snakeReadShedDomain, Reason: snakeReadShedReason}); detailErr == nil {
			return marked.Err()
		}
	}
	return s.Err()
}

// FromGRPC returns a gRPC error as a vtError, translating between error codes.
// However, there are a few errors which are not translated and passed as they
// are. For example, io.EOF since our code base checks for this error to find
// out that a stream has finished.
func FromGRPC(err error) error {
	if err == nil {
		return nil
	}
	if err == io.EOF {
		// Do not wrap io.EOF because we compare against it for finished streams.
		return err
	}
	s := status.Convert(err)
	converted := New(vtrpcpb.Code(s.Code()), err.Error())
	if s.Code() == codes.ResourceExhausted {
		for _, detail := range s.Details() {
			if info, ok := detail.(*errdetails.ErrorInfo); ok && info.Domain == snakeReadShedDomain && info.Reason == snakeReadShedReason {
				return MarkSnakeReadShed(converted)
			}
		}
	}
	return converted
}
