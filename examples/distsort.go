// The paper's distributed sort (§5.3) as a job file (ADR 0015): submit it with
//
//	bin/mr submit -m 8 -r 4 -wait examples/distsort.go /data/out/sorted '/data/input/corpus/*.txt'
//
// It outputs the input's lines in byte order across all output files, so
// that the files, read in order, are the whole input sorted. Its output is
// the compiled-in distsort program's, byte for byte.
package job

import "mapreduce/api"

// Map emits (line, ""): each reduce task sorts its keys already (§4.2).
func Map(ctx api.Context, key, line []byte, out api.Emitter) error {
	return out.Emit(line, nil)
}

// Reduce emits every pair unchanged.
func Reduce(ctx api.Context, line []byte, values func(yield func([]byte) bool), out api.Emitter) error {
	var err error
	values(func(v []byte) bool {
		err = out.Emit(line, v)
		return err == nil
	})
	return err
}

// Partition makes the order global: it sends a key to the range of r that
// holds its first byte, so never to a lower partition than a smaller key.
func Partition(key []byte, r uint32) uint32 {
	if len(key) == 0 {
		return 0
	}
	return uint32(key[0]) * r / 256
}
