//
// Copyright 2026 The InfiniFlow Authors. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"ragflow/internal/common"
)

func localFolderFixture(t *testing.T) (*LocalFolderConnector, string) {
	t.Helper()
	dir := t.TempDir()
	roots, err := json.Marshal(map[string]map[string]string{"tenant-a": {"manuals": dir}})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv(localFolderRootsEnv, string(roots))
	writeLocalFolderFixture(t, dir, localFolderMarker, "manuals\n")
	c, err := NewLocalFolderConnector("tenant-a", map[string]any{"root_alias": "manuals", "sync_deleted_files": true})
	if err != nil {
		t.Fatal(err)
	}
	return c, dir
}

func writeLocalFolderFixture(t *testing.T, dir, name, body string) {
	t.Helper()
	p := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestLocalFolderExportSelection(t *testing.T) {
	c, dir := localFolderFixture(t)
	for _, tc := range []struct {
		tenant string
		config map[string]any
	}{
		{"tenant-b", map[string]any{"root_alias": "manuals"}},
		{"", map[string]any{"root_alias": "manuals"}},
		{"tenant-a", map[string]any{"root_alias": dir}},
		{"tenant-a", map[string]any{"root_alias": "manuals", "path": dir}},
		{"tenant-a", map[string]any{"root_alias": "manuals", "sync_deleted_files": "true"}},
		{"tenant-b", map[string]any{"root_alias": "manuals", "tenant_id": "tenant-a"}},
	} {
		if _, err := NewLocalFolderConnector(tc.tenant, tc.config); err == nil {
			t.Fatalf("accepted export for %q: %v", tc.tenant, tc.config)
		}
	}
	if err := c.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}
	writeLocalFolderFixture(t, dir, localFolderMarker, "wrong\n")
	if err := c.Validate(t.Context()); err == nil || strings.Contains(err.Error(), dir) {
		t.Fatalf("mismatched export marker: got %v", err)
	}
}

func TestLocalFolderFetchMatchesListedRevision(t *testing.T) {
	c, dir := localFolderFixture(t)
	const name = "policies/guide.md"
	writeLocalFolderFixture(t, dir, name, "rev1")
	old := time.Unix(1000, 0)
	p := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	s, err := c.OpenSync(t.Context(), SyncRequest{WindowStart: &start, WindowEnd: start.Add(time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	batch, err := s.NextBatch(t.Context())
	if err != nil || len(batch.Documents) != 1 {
		t.Fatalf("expected a backdated document: %+v, %v", batch, err)
	}
	doc := batch.Documents[0]
	if doc.Blob != nil || doc.FetchRef == nil || doc.SourceID != "local_folder:manuals:"+name || doc.SemanticIdentifier != name || len(doc.Metadata) != 0 || doc.Fingerprint != contentFingerprint([]byte("rev1")) {
		t.Fatalf("unexpected listed document: %+v", doc)
	}
	fetcher := s.(Fetcher)
	got, err := fetcher.Fetch(t.Context(), *doc.FetchRef)
	if err != nil || !bytes.Equal(got, []byte("rev1")) {
		t.Fatalf("fetch = %q, %v", got, err)
	}
	writeLocalFolderFixture(t, dir, name, "rev2")
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
	if _, err := fetcher.Fetch(t.Context(), *doc.FetchRef); err == nil {
		t.Fatal("returned changed bytes for the original fingerprint")
	}
}

func TestLocalFolderFetchRejectsRetiredExport(t *testing.T) {
	c, dir := localFolderFixture(t)
	writeLocalFolderFixture(t, dir, "terms.md", "30 days")
	s, err := c.OpenSync(t.Context(), SyncRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	batch, err := s.NextBatch(t.Context())
	if err != nil || len(batch.Documents) != 1 {
		t.Fatalf("list original terms: %v, %v", batch, err)
	}

	// The old handle still reads the exact bytes we listed. Even the marker
	// matches, but a new export now occupies the configured path.
	if err := os.Rename(dir, filepath.Join(t.TempDir(), "retired")); err != nil {
		t.Fatal(err)
	}
	writeLocalFolderFixture(t, dir, localFolderMarker, "manuals\n")
	writeLocalFolderFixture(t, dir, "terms.md", "45 days")
	got, err := s.(Fetcher).Fetch(t.Context(), *batch.Documents[0].FetchRef)
	if err == nil || got != nil {
		t.Fatalf("fetch from retired export = %q, %v", got, err)
	}

	fresh, err := c.OpenSync(t.Context(), SyncRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	batch, err = fresh.NextBatch(t.Context())
	if err != nil || len(batch.Documents) != 1 {
		t.Fatalf("list replacement terms: %v, %v", batch, err)
	}
	got, err = fresh.(Fetcher).Fetch(t.Context(), *batch.Documents[0].FetchRef)
	if err != nil || string(got) != "45 days" {
		t.Fatalf("fetch from replacement export = %q, %v", got, err)
	}
}

func TestLocalFolderSyncRechecksMountOnFullBatch(t *testing.T) {
	c, dir := localFolderFixture(t)
	for i := 0; i < 2*localFolderBatchSize; i++ {
		writeLocalFolderFixture(t, dir, fmt.Sprintf("%02d.md", i), "terms")
	}
	s, err := c.OpenSync(t.Context(), SyncRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first, err := s.NextBatch(t.Context())
	if err != nil || len(first.Documents) != localFolderBatchSize {
		t.Fatalf("first batch = %d documents, %v", len(first.Documents), err)
	}
	if err := os.Remove(filepath.Join(dir, localFolderMarker)); err != nil {
		t.Fatal(err)
	}
	second, err := s.NextBatch(t.Context())
	if err == nil || errors.Is(err, io.EOF) || len(second.Documents) != 0 || second.Checkpoint != nil {
		t.Fatalf("lost marker returned %d documents, checkpoint %v, error %v", len(second.Documents), second.Checkpoint, err)
	}
	// A later call must not skip the rejected batch and report success.
	writeLocalFolderFixture(t, dir, localFolderMarker, "manuals\n")
	if _, err := s.NextBatch(t.Context()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("failed scan resumed after marker was restored: %v", err)
	}
}

func TestLocalFolderResumeAndPruneInventory(t *testing.T) {
	t.Setenv(common.EnvMaxDocumentUploadSize, "1")
	c, dir := localFolderFixture(t)
	for i := 0; i < localFolderBatchSize+2; i++ {
		writeLocalFolderFixture(t, dir, fmt.Sprintf("file-%02d.txt", i), "")
	}
	writeLocalFolderFixture(t, dir, "oversized.md", "ab")
	writeLocalFolderFixture(t, dir, "unknown.zzzz", "a")
	s, err := c.OpenSync(t.Context(), SyncRequest{})
	if err != nil {
		t.Fatal(err)
	}
	batch, err := s.NextBatch(t.Context())
	s.Close()
	if err != nil || len(batch.Documents) != localFolderBatchSize || batch.Checkpoint == nil {
		t.Fatalf("first batch = %+v, %v", batch, err)
	}
	s, err = c.OpenSync(t.Context(), SyncRequest{Resume: batch.Checkpoint})
	if err != nil {
		t.Fatal(err)
	}
	tail, err := s.NextBatch(t.Context())
	if err != nil || len(tail.Documents) != 2 || tail.Documents[0].SourceID != fmt.Sprintf("local_folder:manuals:file-%02d.txt", localFolderBatchSize) {
		t.Fatalf("resumed batch = %+v, %v", tail, err)
	}
	empty, err := s.(Fetcher).Fetch(t.Context(), *tail.Documents[0].FetchRef)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty file = %q, %v", empty, err)
	}
	_, err = s.NextBatch(t.Context())
	s.Close()
	if err != io.EOF {
		t.Fatalf("sync exhaustion = %v", err)
	}
	p, err := c.OpenPrune(t.Context(), PruneRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var retained []string
	for {
		b, err := p.NextBatch(t.Context())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range b.Documents {
			retained = append(retained, d.SourceID)
		}
	}
	if len(retained) != localFolderBatchSize+3 || !slices.Contains(retained, "local_folder:manuals:oversized.md") {
		t.Fatalf("prune inventory = %v", retained)
	}
	if err := os.Remove(filepath.Join(dir, fmt.Sprintf("file-%02d.txt", localFolderBatchSize-1))); err != nil {
		t.Fatal(err)
	}
	if _, err := c.OpenSync(t.Context(), SyncRequest{Resume: batch.Checkpoint}); !errors.Is(err, ErrSyncResumeInvalid) {
		t.Fatalf("removed resume anchor = %v", err)
	}
}

func TestLocalFolderPruneRechecksMountBeforeEOF(t *testing.T) {
	c, dir := localFolderFixture(t)
	writeLocalFolderFixture(t, dir, "guide.txt", "abc")
	p, err := c.OpenPrune(t.Context(), PruneRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	b, err := p.NextBatch(t.Context())
	if err != nil || len(b.Documents) != 1 {
		t.Fatalf("initial inventory = %+v, %v", b, err)
	}
	if err := os.Remove(filepath.Join(dir, localFolderMarker)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.NextBatch(t.Context()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("lost mount produced authoritative exhaustion: %v", err)
	}
}

func TestLocalFolderPruneSkipsSymlinks(t *testing.T) {
	c, dir := localFolderFixture(t)
	outside := t.TempDir()
	writeLocalFolderFixture(t, outside, "elsewhere.md", "synthetic document")
	for _, link := range []struct{ target, name string }{
		{outside, "linked-dir"}, {filepath.Join(outside, "elsewhere.md"), "linked.md"},
	} {
		if err := os.Symlink(link.target, filepath.Join(dir, link.name)); err != nil {
			t.Skipf("symlink fixture unavailable: %v", err)
		}
	}
	p, err := c.OpenPrune(t.Context(), PruneRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if _, err := p.NextBatch(t.Context()); err != io.EOF {
		t.Fatalf("marked folder containing only links should be empty: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.NextBatch(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled prune = %v", err)
	}
}

func TestLocalFolderPruneRejectsIncompleteDirectoryWalk(t *testing.T) {
	c, dir := localFolderFixture(t)
	for i := 0; i < localFolderBatchSize; i++ {
		writeLocalFolderFixture(t, dir, fmt.Sprintf("item-%02d.md", i), "a")
	}
	writeLocalFolderFixture(t, dir, "z-more/last.md", "b")
	p, err := c.OpenPrune(t.Context(), PruneRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	batch, err := p.NextBatch(t.Context())
	if err != nil || len(batch.Documents) != localFolderBatchSize {
		t.Fatalf("first prune batch = %+v, %v", batch, err)
	}
	// The root listing included this directory, but the walker can no longer read it.
	if err := os.Rename(filepath.Join(dir, "z-more"), filepath.Join(dir, "moved")); err != nil {
		t.Fatal(err)
	}
	if _, err := p.NextBatch(t.Context()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("incomplete directory walk must fail the prune: %v", err)
	}
	if _, err := p.NextBatch(t.Context()); err == nil || errors.Is(err, io.EOF) {
		t.Fatalf("failed prune later reported a complete inventory: %v", err)
	}
}

func TestLocalFolderRenameChangesPathIdentity(t *testing.T) {
	c, dir := localFolderFixture(t)
	writeLocalFolderFixture(t, dir, "draft.md", "unchanged content")
	readOne := func() SourceDocument {
		t.Helper()
		s, err := c.OpenSync(t.Context(), SyncRequest{})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		batch, err := s.NextBatch(t.Context())
		if err != nil || len(batch.Documents) != 1 {
			t.Fatalf("expected a single source document: %+v, %v", batch, err)
		}
		return batch.Documents[0]
	}
	first := readOne()
	if err := os.Rename(filepath.Join(dir, "draft.md"), filepath.Join(dir, "released.md")); err != nil {
		t.Fatal(err)
	}
	second := readOne()
	if first.SourceID == second.SourceID || first.Fingerprint != second.Fingerprint {
		t.Fatalf("rename identity or revision: first=%+v, second=%+v", first, second)
	}
	p, err := c.OpenPrune(t.Context(), PruneRequest{})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	batch, err := p.NextBatch(t.Context())
	if err != nil || len(batch.Documents) != 1 || batch.Documents[0].SourceID != second.SourceID {
		t.Fatalf("rename retain set = %+v, %v", batch, err)
	}
}

func TestLocalFolderPruneRequiresDeletionSetting(t *testing.T) {
	localFolderFixture(t)
	for _, config := range []map[string]any{
		{"root_alias": "manuals"},
		{"root_alias": "manuals", "sync_deleted_files": false},
	} {
		c, err := NewLocalFolderConnector("tenant-a", config)
		if err != nil {
			t.Fatal(err)
		}
		session, err := c.OpenPrune(t.Context(), PruneRequest{})
		if session != nil || !errors.Is(err, ErrPruneUnsupported) {
			t.Fatalf("pruning with settings %v = %v, %v", config, session, err)
		}
	}
}
