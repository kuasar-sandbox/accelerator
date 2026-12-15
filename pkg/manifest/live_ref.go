package manifest

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode"
	"unicode/utf8"
)

// MaxLiveServiceRefBytes excludes receiver routing and snapshot runtime metadata.
const MaxLiveServiceRefBytes = 4096

// LiveLocator identifies a frozen object, independently of its transport,
// receiver, physical carrier and eventual localization. ArtifactID must include
// the producer's role and immutable generation; names alone are not identities.
type LiveLocator struct {
	SandboxID    string `json:"sandboxID"`
	CheckpointID string `json:"checkpointID"`
	ArtifactID   string `json:"artifactID"`
}

// EncodeLiveLocator implements the v1 canonical JSON encoding. In particular,
// HTML characters and U+2028/U+2029 are literal UTF-8, not JSON escapes.
func EncodeLiveLocator(v LiveLocator) (string, error) {
	if v.ArtifactID == "" {
		return "", errors.New("live ref: empty artifactID")
	}
	b := []byte(`{"sandboxID":`)
	var err error
	if b, err = appendLiveString(b, v.SandboxID); err != nil {
		return "", err
	}
	b = append(b, `,"checkpointID":`...)
	if b, err = appendLiveString(b, v.CheckpointID); err != nil {
		return "", err
	}
	b = append(b, `,"artifactID":`...)
	if b, err = appendLiveString(b, v.ArtifactID); err != nil {
		return "", err
	}
	b = append(b, '}')
	encoded := base64.RawURLEncoding.EncodeToString(b)
	if len(encoded)+len("live://") > MaxLiveServiceRefBytes {
		return "", errors.New("live ref: locator exceeds size limit")
	}
	return encoded, nil
}

func appendLiveString(dst []byte, value string) ([]byte, error) {
	if !utf8.ValidString(value) {
		return nil, errors.New("live ref: invalid UTF-8")
	}
	dst = append(dst, '"')
	for _, r := range value {
		if unicode.IsControl(r) {
			return nil, errors.New("live ref: control character in locator")
		}
		if r == '"' || r == '\\' {
			dst = append(dst, '\\')
		}
		dst = utf8.AppendRune(dst, r)
	}
	return append(dst, '"'), nil
}

// ParseLiveLocator rejects every noncanonical encoding, including duplicate or
// reordered keys, escaped Unicode, missing fields and padded base64url.
func ParseLiveLocator(encoded string) (LiveLocator, error) {
	var v LiveLocator
	if len(encoded)+len("live://") > MaxLiveServiceRefBytes {
		return v, errors.New("live ref: locator exceeds size limit")
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(encoded)
	if err != nil || !utf8.Valid(b) {
		return v, errors.New("live ref: invalid locator encoding")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(&v); err != nil {
		return LiveLocator{}, fmt.Errorf("live ref: locator: %w", err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return LiveLocator{}, errors.New("live ref: trailing locator data")
	}
	canonical, err := EncodeLiveLocator(v)
	if err != nil {
		return LiveLocator{}, err
	}
	if canonical != encoded {
		return LiveLocator{}, errors.New("live ref: noncanonical locator")
	}
	return v, nil
}

// NewLiveObjectRef encodes the fixed-size identity of a frozen object.
// The publisher owns the mapping back to a frozen view. Integrity constraints
// and receiver-local routing remain separate qualifiers on the reference.
func NewLiveObjectRef(id [32]byte) Ref {
	return Ref{Scheme: RefSchemeLive, Path: base64.RawURLEncoding.EncodeToString(id[:])}
}

// ParseLiveObjectID accepts only a canonical, unpadded SHA-256-sized ID.
// Legacy JSON locators have a separate parser and cannot be this short.
func ParseLiveObjectID(encoded string) ([32]byte, error) {
	var id [32]byte
	if len(encoded) != base64.RawURLEncoding.EncodedLen(len(id)) {
		return id, errors.New("live ref: wrong object ID length")
	}
	n, err := base64.RawURLEncoding.Strict().Decode(id[:], []byte(encoded))
	if err != nil || n != len(id) {
		return [32]byte{}, errors.New("live ref: noncanonical object ID")
	}
	return id, nil
}

// NewLiveRef constructs the unqualified service reference for a frozen locator.
func NewLiveRef(v LiveLocator) (Ref, error) {
	path, err := EncodeLiveLocator(v)
	if err != nil {
		return Ref{}, err
	}
	return Ref{Scheme: RefSchemeLive, Path: path}, nil
}

// Service removes receiver routing and outer runtime metadata, preserving any
// declared content constraint. Only this projection may be sent to a server.
func (r Ref) Service() Ref {
	r.Source = ""
	r.Runtime = RuntimeIdentity{}
	return r
}

// ValidLiveSourceName checks the receiver-local source alias grammar.
func ValidLiveSourceName(s string) bool {
	if len(s) < 1 || len(s) > 64 || !asciiLetter(s[0]) {
		return false
	}
	for i := 1; i < len(s); i++ {
		if !asciiAlphaNumeric(s[i]) && s[i] != '_' && s[i] != '-' {
			return false
		}
	}
	return true
}

func asciiLetter(b byte) bool { return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' }

func parseLiveRef(raw string) (Ref, error) {
	parts := strings.Split(strings.TrimPrefix(raw, "live://"), "@")
	r := Ref{Scheme: RefSchemeLive, Path: parts[0]}
	for _, part := range parts[1:] {
		kind, value, ok := strings.Cut(part, ":")
		if !ok || value == "" || r.Source != "" {
			return Ref{}, errors.New("live ref: invalid or out-of-order qualifier")
		}
		switch kind {
		case "digest", "hmac":
			if r.DigestScheme != "" {
				return Ref{}, errors.New("live ref: multiple identity qualifiers")
			}
			r.DigestScheme, r.Digest = kind, value
		case "source":
			r.Source = value
		default:
			return Ref{}, fmt.Errorf("live ref: unsupported qualifier %q", kind)
		}
	}
	if err := r.Validate(); err != nil {
		return Ref{}, err
	}
	return r, nil
}

func (r Ref) validateLive() error {
	if r.Location != "" {
		return errors.New("live ref: location qualifier is not allowed")
	}
	if len(r.Path) == base64.RawURLEncoding.EncodedLen(32) {
		if _, err := ParseLiveObjectID(r.Path); err != nil {
			return err
		}
	} else if _, err := ParseLiveLocator(r.Path); err != nil {
		return err
	}
	if (r.DigestScheme == "") != (r.Digest == "") {
		return errors.New("live ref: identity scheme and digest must be set together")
	}
	if r.DigestScheme != "" {
		if r.DigestScheme != "digest" && r.DigestScheme != "hmac" {
			return errors.New("live ref: only digest or hmac identity is allowed")
		}
		if len(r.Digest) != 64 || strings.ToLower(r.Digest) != r.Digest {
			return errors.New("live ref: identity must be 64 lowercase hex characters")
		}
		if _, err := ParseHexKey(r.Digest); err != nil {
			return fmt.Errorf("live ref: identity: %w", err)
		}
	}
	if r.Source != "" && !ValidLiveSourceName(r.Source) {
		return errors.New("live ref: invalid source name")
	}
	if len(r.Service().String()) > MaxLiveServiceRefBytes {
		return errors.New("live ref: service reference exceeds size limit")
	}
	return nil
}
