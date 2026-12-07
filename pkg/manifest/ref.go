package manifest

import (
	"fmt"
	"path/filepath"
	"strings"
)

const (
	RefSchemeManifest = "manifest"
	RefSchemeFile     = "file"
	RefSchemeLive     = "live"
)

// Ref is the canonical logical reference shared by manifest-backed and local
// file-backed data. DigestScheme and Digest carry one optional identity
// qualifier: @digest, @hmac, or @manifest. @digest is the plaintext carrier
// identity, @hmac is its keyed external identity, and @manifest selects a root
// Manifest from a multi-Manifest Bundle.
// Location is the logical name from an optional @location qualifier. Host
// paths for locations are deliberately not part of Ref.
// Runtime is an optional, terminal snapshot runtime declaration. It does not
// change content identity; use Base when referring to a carrier or parent.
type Ref struct {
	Scheme       string
	Path         string
	DigestScheme string
	Digest       string
	Location     string
	// Source is a receiver-local route for live references, never a service identity.
	Source  string
	Runtime RuntimeIdentity
}

// ParseRef parses one manifest or file reference. A manifest reference always
// contains exactly one content key. File qualifiers, when present, have the
// fixed order @digest|@hmac|@manifest then @location. Either reference may end
// with one @runtime:<basename>:digest:<digest> declaration.
// Within a qualified file reference, @runtime in the path is literal. For a
// bare file path that itself looks like a declaration, use ParseBaseRef when
// the caller's context does not permit snapshot metadata.
func ParseRef(raw string) (Ref, error) {
	raw, runtime, err := parseRuntimeAnnotation(raw)
	if err != nil {
		return Ref{}, err
	}
	ref, err := ParseBaseRef(raw)
	if err != nil {
		return Ref{}, err
	}
	ref.Runtime = runtime
	return ref, nil
}

// ParseBaseRef parses the original manifest/file grammar without recognizing
// snapshot runtime metadata. Use it when the field explicitly names a host
// artifact or another base file: @runtime may be part of its historical path.
// It is not a fallback for an invalid snapshot declaration.
func ParseBaseRef(raw string) (Ref, error) {
	var ref Ref
	switch {
	case strings.HasPrefix(raw, RefSchemeLive+"://"):
		return parseLiveRef(raw)
	case strings.HasPrefix(raw, RefSchemeManifest+"://"):
		key, err := ParseHexKey(strings.TrimPrefix(raw, RefSchemeManifest+"://"))
		if err != nil {
			return ref, fmt.Errorf("manifest ref: %w", err)
		}
		ref = Ref{Scheme: RefSchemeManifest, Path: HexKey(key)}
	case strings.HasPrefix(raw, RefSchemeFile+"://"):
		value := strings.TrimPrefix(raw, RefSchemeFile+"://")
		if strings.Contains(value, "@sha256:") {
			return ref, fmt.Errorf("file ref: unsupported identity qualifier @sha256")
		}
		if i := strings.LastIndex(value, "@location:"); i >= 0 {
			ref.Location = value[i+len("@location:"):]
			if ref.Location == "" {
				return ref, fmt.Errorf("file ref: location name is empty")
			}
			value = value[:i]
		}
		digest := strings.LastIndex(value, "@digest:")
		hmac := strings.LastIndex(value, "@hmac:")
		manifest := strings.LastIndex(value, "@manifest:")
		qualifierCount := 0
		for _, position := range []int{digest, hmac, manifest} {
			if position >= 0 {
				qualifierCount++
			}
		}
		if qualifierCount > 1 {
			return ref, fmt.Errorf("file ref: multiple identity qualifiers")
		}
		if i := max(digest, hmac, manifest); i >= 0 {
			qualifier := "@digest:"
			ref.DigestScheme = "digest"
			switch i {
			case hmac:
				qualifier = "@hmac:"
				ref.DigestScheme = "hmac"
			case manifest:
				qualifier = "@manifest:"
				ref.DigestScheme = "manifest"
			}
			ref.Digest = value[i+len(qualifier):]
			if ref.Digest == "" {
				return ref, fmt.Errorf("file ref: %s identity is empty", ref.DigestScheme)
			}
			value = value[:i]
		}
		if strings.Contains(value, "@digest:") || strings.Contains(value, "@hmac:") ||
			strings.Contains(value, "@manifest:") || strings.Contains(value, "@location:") {
			return ref, fmt.Errorf("file ref: duplicate or out-of-order qualifier")
		}
		ref.Scheme = RefSchemeFile
		ref.Path = value
	default:
		return ref, fmt.Errorf("ref: unsupported scheme in %q", raw)
	}
	if err := ref.Validate(); err != nil {
		return Ref{}, err
	}
	return ref, nil
}

// Validate checks the canonical reference fields without consulting host
// configuration or the filesystem.
func (r Ref) Validate() error {
	if err := r.Runtime.Validate(); err != nil {
		return err
	}
	if r.Scheme != RefSchemeLive && r.Source != "" {
		return fmt.Errorf("ref: source qualifier requires live scheme")
	}
	switch r.Scheme {
	case RefSchemeLive:
		return r.validateLive()
	case RefSchemeManifest:
		if r.DigestScheme != "" || r.Digest != "" || r.Location != "" {
			return fmt.Errorf("manifest ref: qualifiers are not allowed")
		}
		if _, err := ParseHexKey(r.Path); err != nil {
			return fmt.Errorf("manifest ref: %w", err)
		}
	case RefSchemeFile:
		if r.Path == "" {
			return fmt.Errorf("file ref: path is required")
		}
		if (r.DigestScheme == "") != (r.Digest == "") {
			return fmt.Errorf("file ref: digest scheme and digest must be set together")
		}
		if r.Digest != "" {
			if r.DigestScheme != "digest" && r.DigestScheme != "hmac" && r.DigestScheme != "manifest" {
				return fmt.Errorf("file ref: unsupported identity scheme %q", r.DigestScheme)
			}
			if len(r.Digest) != 64 || strings.ToLower(r.Digest) != r.Digest {
				return fmt.Errorf("file ref: %s identity must be 64 lowercase hex characters", r.DigestScheme)
			}
			if _, err := ParseHexKey(r.Digest); err != nil {
				return fmt.Errorf("file ref: %s identity: %w", r.DigestScheme, err)
			}
		}
		if r.Location != "" {
			if !validLocationName(r.Location) {
				return fmt.Errorf("file ref: invalid location name %q", r.Location)
			}
			if r.Path == "." || r.Path == ".." || filepath.Base(r.Path) != r.Path || strings.ContainsAny(r.Path, `/\\`) {
				return fmt.Errorf("file ref: located path %q must be a basename", r.Path)
			}
		}
	default:
		return fmt.Errorf("ref: unsupported scheme %q", r.Scheme)
	}
	return nil
}

// String formats a validated Ref in canonical qualifier order. Callers that
// construct Ref values directly should call Validate before persisting it.
func (r Ref) String() string {
	value := r.Scheme + "://" + r.Path
	if r.Digest != "" {
		value += "@" + r.DigestScheme + ":" + r.Digest
	}
	if r.Location != "" {
		value += "@location:" + r.Location
	}
	if r.Source != "" {
		value += "@source:" + r.Source
	}
	if !r.Runtime.IsZero() {
		value += "@runtime:" + r.Runtime.Basename + ":digest:" + r.Runtime.Digest
	}
	return value
}

// Base returns the reference without its snapshot runtime declaration. Content
// lookup, physical carriers and immutable parent graphs use this identity.
func (r Ref) Base() Ref {
	r.Runtime = RuntimeIdentity{}
	return r
}

// Portable reports whether the reference contains no node-local file path.
func (r Ref) Portable() bool {
	return r.Scheme == RefSchemeManifest || r.Scheme == RefSchemeLive || (r.Scheme == RefSchemeFile && r.Location != "")
}

func validLocationName(name string) bool {
	if name == "" || !asciiAlphaNumeric(name[0]) {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !asciiAlphaNumeric(c) && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func asciiAlphaNumeric(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
}
