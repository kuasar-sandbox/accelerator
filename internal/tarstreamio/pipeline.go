// Package tarstreamio shares internal scheduling hints between flatten and tarstream.
package tarstreamio

import "io"

// PipelinedWriter opts into overlapping identity calculation with payload reads.
type PipelinedWriter struct{ io.Writer }
