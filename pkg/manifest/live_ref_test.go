package manifest

import (
	"encoding/base64"
	"strings"
	"testing"
)

const liveVector = "live://eyJzYW5kYm94SUQiOiJzMSIsImNoZWNrcG9pbnRJRCI6ImMxIiwiYXJ0aWZhY3RJRCI6IkUvZzEvdjEifQ"

func TestLiveRefCanonicalIdentityAndProjection(t *testing.T) {
	v := LiveLocator{SandboxID: "s1", CheckpointID: "c1", ArtifactID: "E/g1/v1"}
	r, err := NewLiveRef(v)
	if err != nil || r.String() != liveVector {
		t.Fatalf("canonical vector: %s %v", r.String(), err)
	}
	r.DigestScheme, r.Digest = "digest", strings.Repeat("a", 64)
	r.Source = "Destination_2"
	r.Runtime = RuntimeIdentity{Basename: "runtime.img", Digest: strings.Repeat("b", 64)}
	parsed, err := ParseRef(r.String())
	if err != nil || parsed != r {
		t.Fatalf("round trip: %#v %v", parsed, err)
	}
	if parsed.Service().String() != liveVector+"@digest:"+strings.Repeat("a", 64) || !parsed.Portable() {
		t.Fatalf("service projection: %s", parsed.Service().String())
	}
	if parsed.Base().Source != r.Source || !parsed.Base().Runtime.IsZero() {
		t.Fatal("base projection lost receiver scope")
	}
}

func TestLiveLocatorUnicodeCanonicalEncoding(t *testing.T) {
	v := LiveLocator{SandboxID: "沙箱<>&\u2028\u2029", ArtifactID: "E/\"\\/代次"}
	r, err := NewLiveRef(v)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := base64.RawURLEncoding.DecodeString(r.Path)
	if strings.Contains(string(b), `\u`) || !strings.Contains(string(b), "<>&\u2028\u2029") {
		t.Fatalf("escaped scalar: %s", b)
	}
	parsed, err := ParseLiveLocator(r.Path)
	if err != nil || parsed != v {
		t.Fatalf("Unicode round trip: %#v %v", parsed, err)
	}
}

func TestLiveRefRejectsAmbiguousIdentities(t *testing.T) {
	for _, raw := range []string{
		`{"checkpointID":"c1","sandboxID":"s1","artifactID":"E/g1/v1"}`,
		`{"sandboxID":"s1","sandboxID":"s1","checkpointID":"c1","artifactID":"E/g1/v1"}`,
		`{"sandboxID":"s1","checkpointID":"c1","artifactID":"E/g1/v1","extra":true}`,
		`{"sandboxID":"s1","artifactID":"E/g1/v1"}`,
		`{"sandboxID":"s1","checkpointID":"c1","artifactID":""}`,
		`{"sandboxID":"s1","checkpointID":"c1","artifactID":"\u0045/g1/v1"}`,
		`{"sandboxID":"s1","checkpointID":"c1","artifactID":"E\n1"}`,
		`{"sandboxID":"s1","checkpointID":"c1","artifactID":"\ud800"}`,
		`{"sandboxID":null,"checkpointID":"c1","artifactID":"E/g1/v1"}`,
	} {
		if _, err := ParseRef("live://" + base64.RawURLEncoding.EncodeToString([]byte(raw))); err == nil {
			t.Errorf("accepted noncanonical locator: %s", raw)
		}
	}
	for _, suffix := range []string{
		"=", "@source:", "@source:1wrong", "@source:A@source:B",
		"@digest:" + strings.Repeat("a", 64) + "@hmac:" + strings.Repeat("b", 64),
		"@source:A@digest:" + strings.Repeat("a", 64),
		"@digest:" + strings.Repeat("A", 64), "@location:A", "@manifest:" + strings.Repeat("a", 64),
	} {
		if _, err := ParseRef(liveVector + suffix); err == nil {
			t.Errorf("accepted qualifier: %s", suffix)
		}
	}
	for _, s := range []string{"\x00", "\u0085", string([]byte{0xff})} {
		if _, err := NewLiveRef(LiveLocator{ArtifactID: s}); err == nil {
			t.Errorf("accepted control/invalid scalar: %q", s)
		}
	}
	if _, err := NewLiveRef(LiveLocator{ArtifactID: strings.Repeat("x", 4096)}); err == nil {
		t.Fatal("accepted oversized locator")
	}
}

func TestLiveObjectRef(t *testing.T) {
	var id [32]byte
	for i := range id {
		id[i] = byte(i)
	}
	const path = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
	ref := NewLiveObjectRef(id)
	if ref.String() != "live://"+path {
		t.Fatal(ref)
	}
	if got, err := ParseLiveObjectID(path); err != nil || got != id {
		t.Fatalf("id %x: %v", got, err)
	}
	for _, qualifier := range []string{"digest", "hmac"} {
		r := ref
		r.DigestScheme, r.Digest = qualifier, strings.Repeat("d", 64)
		r.Source = strings.Repeat("s", 64)
		r.Runtime = RuntimeIdentity{Basename: strings.Repeat("r", MaxRuntimeBasenameBytes), Digest: strings.Repeat("b", 64)}
		parsed, err := ParseRef(r.String())
		if err != nil || parsed != r || len(r.Base().String()) > 194 || len(r.String()) > 530 {
			t.Fatalf("round trip %+v: %v", parsed, err)
		}
		if parsed.Service().String() != "live://"+path+"@"+qualifier+":"+r.Digest {
			t.Fatal(parsed.Service())
		}
	}
	if _, err := ParseLiveObjectID(strings.TrimPrefix(liveVector, "live://")); err == nil {
		t.Error("legacy JSON interpreted as short ID")
	}
	for _, bad := range []string{path + "=", path[:42], path + "A", path[:42] + "9", path[:20] + "\n" + path[21:], path[:42] + "/", path[:42] + "+"} {
		if _, err := ParseLiveObjectID(bad); err == nil {
			t.Errorf("accepted malformed ID %q", bad)
		}
		if _, err := ParseRef("live://" + bad); err == nil {
			t.Errorf("accepted malformed ref %q", bad)
		}
	}
	for _, suffix := range []string{"@source:a@source:b", "@location:disk", "@digest:abc", "@source:s@digest:" + strings.Repeat("a", 64)} {
		if _, err := ParseRef(ref.String() + suffix); err == nil {
			t.Errorf("accepted qualifier %q", suffix)
		}
	}
}
