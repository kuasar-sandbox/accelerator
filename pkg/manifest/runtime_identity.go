package manifest

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	// MaxRuntimeBasenameBytes is the filename limit of a runtime declaration.
	MaxRuntimeBasenameBytes = 255
	// MaxRuntimeAnnotationBytes includes @runtime:, :digest: and the content digest.
	MaxRuntimeAnnotationBytes = len("@runtime:") + MaxRuntimeBasenameBytes + len(":digest:") + 64
)

// RuntimeIdentity declares the guest runtime required by a snapshot. It is
// scheduling metadata, not part of the snapshot's content or carrier identity.
// The zero value represents a legacy reference with no runtime declaration.
type RuntimeIdentity struct {
	Basename string
	Digest   string
}

func (r RuntimeIdentity) IsZero() bool { return r == (RuntimeIdentity{}) }

// Validate checks a declaration without reading a runtime artifact.
func (r RuntimeIdentity) Validate() error {
	if r.IsZero() {
		return nil
	}
	if err := ValidateRuntimeAnnotationBasename(r.Basename); err != nil {
		return err
	}
	if len(r.Digest) != 64 || strings.ToLower(r.Digest) != r.Digest {
		return fmt.Errorf("runtime ref: digest must be 64 lowercase hex characters")
	}
	if _, err := ParseHexKey(r.Digest); err != nil {
		return fmt.Errorf("runtime ref: digest: %w", err)
	}
	return nil
}

// ValidateRuntimeAnnotationBasename checks whether a basename can be represented
// in snapshot scheduling metadata. These wire-format limits are not runtime
// artifact naming requirements; runtimes without a representable declaration
// can still be bound and verified using their original file identity.
func ValidateRuntimeAnnotationBasename(name string) error {
	if name == "" || name == "." || name == ".." ||
		len(name) > MaxRuntimeBasenameBytes || strings.ContainsAny(name, "/\\") ||
		!utf8.ValidString(name) || strings.IndexFunc(name, unicode.IsControl) >= 0 {
		return fmt.Errorf("runtime ref: annotation name must be a UTF-8 basename of at most %d bytes without control characters", MaxRuntimeBasenameBytes)
	}
	for _, marker := range []string{"@runtime", "@digest:", "@hmac:", "@manifest:", "@location:", "@sha256:"} {
		if strings.Contains(name, marker) {
			return fmt.Errorf("runtime ref: reserved qualifier in runtime annotation basename")
		}
	}
	return nil
}

func parseRuntimeAnnotation(raw string) (string, RuntimeIdentity, error) {
	var runtime RuntimeIdentity
	i := strings.Index(raw, "@runtime")
	if strings.HasPrefix(raw, RefSchemeFile+"://") {
		// The original file grammar reserves only identity and location
		// qualifiers. A runtime marker within that grammar's path is literal.
		// In a bare file reference the exact @runtime: marker retains its v0.2
		// snapshot meaning; callers with an explicit base-file context use
		// ParseBaseRef to preserve even an annotation-looking filename.
		firstQualifier := -1
		for _, marker := range []string{"@digest:", "@hmac:", "@manifest:", "@location:", "@sha256:"} {
			if position := strings.Index(raw, marker); position >= 0 && (firstQualifier < 0 || position < firstQualifier) {
				firstQualifier = position
			}
		}
		if firstQualifier < 0 {
			i = strings.Index(raw, "@runtime:")
		} else {
			i = strings.Index(raw[firstQualifier:], "@runtime")
			if i >= 0 {
				i += firstQualifier
			}
		}
	}
	if i < 0 {
		return raw, runtime, nil
	}
	value, ok := strings.CutPrefix(raw[i:], "@runtime:")
	if !ok || strings.Contains(value, "@runtime") {
		return "", runtime, fmt.Errorf("runtime ref: malformed or duplicate annotation")
	}
	separator := strings.LastIndex(value, ":digest:")
	if separator < 0 {
		return "", runtime, fmt.Errorf("runtime ref: basename and digest are required")
	}
	runtime = RuntimeIdentity{Basename: value[:separator], Digest: value[separator+len(":digest:"):]}
	if runtime.Basename == "" || runtime.Digest == "" {
		return "", RuntimeIdentity{}, fmt.Errorf("runtime ref: basename and digest are required")
	}
	if err := runtime.Validate(); err != nil {
		return "", RuntimeIdentity{}, err
	}
	return raw[:i], runtime, nil
}
