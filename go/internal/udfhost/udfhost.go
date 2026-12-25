// Package udfhost runs a job file's functions in a process of their own, the
// host, when they are not in the worker's language (ADR 0029). A Go worker
// runs Python job files this way, and a Python worker Go ones.
//
// The two sides exchange the messages of proto/mapreduce/v1/udf.proto over
// the host's standard input and output, in turns and many records at a time.
// client.go is the worker's side, serve.go the host for Go job files. The
// host for Python ones is python/mapreduce_reloaded/udf.py.
package udfhost

import (
	"encoding/binary"
	"fmt"
	"io"

	"google.golang.org/protobuf/proto"

	pb "github.com/exios66/mapreduce-reloaded/go/gen/mapreduce/v1"
)

// The functions a host can be called for.
const (
	Map     = pb.UdfFunction_UDF_FUNCTION_MAP
	Combine = pb.UdfFunction_UDF_FUNCTION_COMBINE
	Reduce  = pb.UdfFunction_UDF_FUNCTION_REDUCE
)

// SkippedRecords counts the bad records and groups left out (§4.6).
const SkippedRecords = "skipped.records"

// flushBytes is how many bytes of records, or of a side file, either side
// gathers before it sends them. A variable for the tests.
var flushBytes = 256 << 10

// pairBytes is what a record counts for besides its bytes: small ones cost
// this much to hold.
const pairBytes = 16

// maxMessage bounds what a message's length may claim: what protobuf allows.
const maxMessage = 1<<31 - 1

func writeMessage(w io.Writer, m proto.Message) error {
	b, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 4, 4+proto.Size(m)), m)
	if err != nil {
		return err
	}
	if len(b)-4 > maxMessage {
		return fmt.Errorf("udfhost: a message of %d bytes is too big", len(b)-4)
	}
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	_, err = w.Write(b)
	return err
}

// readMessage returns io.EOF if there is no other message.
func readMessage(r io.Reader, m proto.Message) error {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(head[:])
	if size > maxMessage {
		return fmt.Errorf("udfhost: a message of %d bytes is too big", size)
	}
	b := make([]byte, size)
	if _, err := io.ReadFull(r, b); err != nil {
		return io.ErrUnexpectedEOF
	}
	return proto.Unmarshal(b, m)
}

// Failure is an error of the user's code.
type Failure struct {
	Message string
	// Record is the input record or key group whose function crashed, if one
	// did (§4.6).
	Record *uint64
	// Fatal says that the job file does not load, so no attempt can succeed.
	Fatal bool
}

func (f *Failure) Error() string { return f.Message }
