// Package tarstreamio shares internal scheduling hints between flatten and tarstream.
package tarstreamio

import "io"

// MinPipelineBytes is the minimum packed size for an asynchronous digest.
const MinPipelineBytes = 1 << 20

// PipelinedWriter opts into overlapping identity calculation with payload reads.
type PipelinedWriter struct{ io.Writer }
