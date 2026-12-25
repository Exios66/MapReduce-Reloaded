// The paper's inverted index (§2.3) as a job file (ADR 0015): submit it with
//
//	bin/mr submit -m 8 -r 4 -wait examples/invertedindex.go /data/out/index '/data/input/corpus/*.txt'
//
// It outputs each word with the input files it occurs in: their base names,
// sorted, without duplicates, and joined by commas. Its output is the
// compiled-in invertedindex program's, byte for byte.
package job

import (
	"path/filepath"
	"sort"
	"strings"

	"mapreduce/api"
)

// Map emits (word, file) for each word of a line.
func Map(ctx api.Context, key, value []byte, out api.Emitter) error {
	file := []byte(filepath.Base(ctx.Input()))
	for _, word := range api.Words(value) {
		if err := out.Emit(word, file); err != nil {
			return err
		}
	}
	return nil
}

// distinct returns the sorted, distinct values.
func distinct(values func(yield func([]byte) bool)) []string {
	seen := map[string]bool{}
	var all []string
	values(func(v []byte) bool {
		if s := string(v); !seen[s] {
			seen[s] = true
			all = append(all, s)
		}
		return true
	})
	sort.Strings(all)
	return all
}

// Combine drops a map task's repeats of a (word, file) pair.
func Combine(ctx api.Context, word []byte, files func(yield func([]byte) bool), out api.Emitter) error {
	for _, f := range distinct(files) {
		if err := out.Emit(word, []byte(f)); err != nil {
			return err
		}
	}
	return nil
}

// Reduce emits a word and its files.
func Reduce(ctx api.Context, word []byte, files func(yield func([]byte) bool), out api.Emitter) error {
	return out.Emit(word, []byte(strings.Join(distinct(files), ",")))
}
