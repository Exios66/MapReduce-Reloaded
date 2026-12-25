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
	"errors"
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

// maxPair is the most bytes a key and its value may have together: what an
// MRKV file holds (kv.MaxBlockSize), so map output has the limit anyway. A
// variable for the tests.
var maxPair = 64 << 20

// replyRoom is how much longer than a pair of maxPair a reply may be: it also
// carries what user code counted and logged since the last one. The worker
// must make room for a whole reply, so it takes no longer one.
const replyRoom = 32 << 20

// maxRequest is the longest request: what protobuf allows. The records in it
// come from the job's input, which no host can make longer.
const maxRequest = 1<<31 - 1

// errTooLong is the error of a message over its limit.
var errTooLong = errors.New("the job's functions sent too much at once")

func tooLong(size, most int) error {
	return fmt.Errorf("%w: a message of %d bytes; the most is %d", errTooLong, size, most)
}

// writeMessage writes m unless it is longer than most.
func writeMessage(w io.Writer, m proto.Message, most int) error {
	size := proto.Size(m)
	if size > most {
		return tooLong(size, most)
	}
	b, err := proto.MarshalOptions{}.MarshalAppend(make([]byte, 4, 4+size), m)
	if err != nil {
		return err
	}
	binary.BigEndian.PutUint32(b, uint32(len(b)-4))
	_, err = w.Write(b)
	return err
}

// readMessage returns io.EOF if there is no other message. It refuses one
// longer than most before it makes room for it.
func readMessage(r io.Reader, m proto.Message, most int) error {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return err
	}
	size := int(binary.BigEndian.Uint32(head[:]))
	if size > most {
		return tooLong(size, most)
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
