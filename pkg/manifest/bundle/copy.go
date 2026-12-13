package bundle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"github.com/kuasar-sandbox/accelerator/pkg/cache"
	"github.com/kuasar-sandbox/accelerator/pkg/manifest/codec"
	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

// CopySession verifies each immutable Bundle member once per Reader while assembling one output.
// Keep the source Readers open and unchanged for the lifetime of the session.
type CopySession struct {
	writer  *Writer
	readers map[*Reader]*copiedMembers
}

type copiedMembers struct {
	manifests map[store.ContentKey]struct{}
	chunks    map[store.ContentKey]struct{}
}

// NewCopySession starts with no previously verified source members.
func (w *Writer) NewCopySession() *CopySession {
	return &CopySession{writer: w, readers: make(map[*Reader]*copiedMembers)}
}

// CopyManifest copies one complete physical closure with this session's verification history.
func (s *CopySession) CopyManifest(ctx context.Context, key store.ContentKey, source *Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	members := s.readers[source]
	if members == nil {
		members = &copiedMembers{manifests: make(map[store.ContentKey]struct{}), chunks: make(map[store.ContentKey]struct{})}
	}
	if _, ok := members.manifests[key]; ok {
		_, err := s.writer.AdmitWrite(ctx)
		return err
	}
	if err := s.writer.copyFromBundle(ctx, key, source, members.chunks); err != nil {
		return err
	}
	members.manifests[key] = struct{}{}
	s.readers[source] = members
	return nil
}

// CopyManifestFromBundle copies one exact complete layer when the recorded
// source and destination write admissions match. The authenticated Manifest key
// table preserves the actual Chunk keys, including any writer-side extra salt.
func (w *Writer) CopyManifestFromBundle(ctx context.Context, key store.ContentKey, source *Reader) error {
	return w.copyFromBundle(ctx, key, source, make(map[store.ContentKey]struct{}))
}

func (w *Writer) copyFromBundle(ctx context.Context, key store.ContentKey, source *Reader, seen map[store.ContentKey]struct{}) error {
	if source == nil {
		return fmt.Errorf("manifest bundle: source Bundle is required")
	}
	if source.Admission() != w.admission {
		return fmt.Errorf("manifest bundle: cannot copy objects across different admissions")
	}
	return w.copyManifest(ctx, key, source.Getter(), seen)
}

// CopyManifest copies exact physical bytes from a caller-owned Bundle-only or
// Store Getter. It force-checks each physical ContentKey and complete Chunk
// closure. Source/target write-admission compatibility is established by the
// caller (or by CopyManifestFromBundle).
func (w *Writer) CopyManifest(ctx context.Context, key store.ContentKey, source cache.Getter) error {
	return w.copyManifest(ctx, key, source, make(map[store.ContentKey]struct{}))
}

func (w *Writer) copyManifest(ctx context.Context, key store.ContentKey, source cache.Getter, seen map[store.ContentKey]struct{}) error {
	if source == nil {
		return fmt.Errorf("manifest bundle: copy source Getter is required")
	}
	manifestBlob, err := getVerified(ctx, source, store.PartitionManifest, key)
	if err != nil {
		return err
	}
	manifestData := manifestBlob.Bytes()
	manifest, _, err := codec.Unmarshal(manifestData)
	if err != nil {
		manifestBlob.Release()
		return fmt.Errorf("manifest bundle: copied Manifest %s parse: %w", hex.EncodeToString(key[:]), err)
	}
	for _, entry := range manifest.Entries {
		if entry.IsZero {
			continue
		}
		chunkKey := store.ContentKey(entry.CiphertextHash)
		if _, ok := seen[chunkKey]; ok {
			continue
		}
		chunkBlob, err := getVerified(ctx, source, store.PartitionChunk, chunkKey)
		if err != nil {
			manifestBlob.Release()
			return fmt.Errorf("manifest bundle: copy Manifest %s closure: %w", hex.EncodeToString(key[:]), err)
		}
		_, putErr := w.Put(ctx, w.admission, store.PartitionChunk, chunkKey, chunkBlob.Bytes())
		chunkBlob.Release()
		if putErr != nil {
			manifestBlob.Release()
			return putErr
		}
		seen[chunkKey] = struct{}{}
	}
	_, err = w.Put(ctx, w.admission, store.PartitionManifest, key, manifestData)
	manifestBlob.Release()
	return err
}

func getVerified(ctx context.Context, source cache.Getter, partition store.Partition, key store.ContentKey) (cache.Blob, error) {
	result, blob, err := source.Get(ctx, partition, key)
	if err != nil {
		if blob != nil {
			blob.Release()
		}
		return nil, err
	}
	if result != cache.CacheHit || blob == nil {
		if blob != nil {
			blob.Release()
		}
		return nil, fmt.Errorf("manifest bundle: %s %s not found", partition, hex.EncodeToString(key[:]))
	}
	if sha256.Sum256(blob.Bytes()) != key {
		blob.Release()
		return nil, fmt.Errorf("manifest bundle: %s %s physical ContentKey mismatch", partition, hex.EncodeToString(key[:]))
	}
	return blob, nil
}
