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

package syncer

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"ragflow/internal/dao"
	"ragflow/internal/entity"
	"ragflow/internal/service"
	"ragflow/internal/syncer/connector"
)

func localFolderTestExport(t *testing.T) string {
	t.Helper()
	root, other := t.TempDir(), t.TempDir()
	exports, err := json.Marshal(map[string]map[string]string{
		"tenant-1": {"manuals": root},
		"tenant-2": {"manuals": other},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAGFLOW_LOCAL_FOLDER_ROOTS", string(exports))
	for _, dir := range []string{root, other} {
		localFolderTestWrite(t, dir, ".ragflow-source", "manuals\n")
	}
	localFolderTestWrite(t, other, "other.txt", "different tenant")
	return root
}

func localFolderTestWrite(t *testing.T, root, name, content string) string {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Exercise each scheduled task through the production worker, built-in factory,
// and SQLite task state. Only the final document store, sink and deleter are fakes.
func localFolderTestWorker(t *testing.T, taskType string, store fakeStore, sink *fakeSink, deleter *fakeDeleter) func() entity.SyncLogs {
	t.Helper()
	db := setupSyncerDB(t)
	insertTaskContext(t, db, "local-connector", "local-kb", "local-task", taskType)
	config := entity.ConnectorConfig{"root_alias": "manuals", "sync_deleted_files": true}
	if err := db.Model(&entity.Connector{}).Where("id = ?", "local-connector").Updates(map[string]any{
		"source": connector.LocalFolderSource, "config": config,
	}).Error; err != nil {
		t.Fatal(err)
	}
	taskDAO := dao.NewSyncTaskDAO(db)
	tasks := service.NewSyncTaskService(taskDAO)
	registry := connector.NewRegistry()
	connector.RegisterBuiltIns(registry)
	prune := service.NewSyncPruneService(deleter, store)
	coordinator := newCoordinator(taskDAO, tasks, registry, sink, prune, store)
	t.Cleanup(coordinator.executor.Close)
	worker := NewTaskWorker(make(chan TaskEnvelope, 1), taskDAO, tasks, coordinator, NewConnectorLock())
	return func() entity.SyncLogs {
		t.Helper()
		var pending entity.SyncLogs
		if err := db.Where("connector_id = ? AND kb_id = ? AND task_type = ? AND status = ?",
			"local-connector", "local-kb", taskType, dao.SyncStatusSchedule).First(&pending).Error; err != nil {
			t.Fatal(err)
		}
		worker.handle(t.Context(), TaskEnvelope{TaskID: pending.ID, Handle: &fakeTaskHandle{}})
		var result entity.SyncLogs
		if err := db.First(&result, "id = ?", pending.ID).Error; err != nil {
			t.Fatal(err)
		}
		return result
	}
}

func localFolderRequireDone(t *testing.T, result entity.SyncLogs) {
	t.Helper()
	if result.Status != dao.SyncStatusDone || result.ErrorCount != 0 {
		t.Fatalf("task %s: status %s, errors %d: %s", result.ID, result.Status, result.ErrorCount, result.ErrorMsg)
	}
}

func TestLocalFolderWorkerRefreshesPreservedTimeEdits(t *testing.T) {
	root := localFolderTestExport(t)
	oldTime := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC)
	write := func(name, text string) {
		t.Helper()
		path := localFolderTestWrite(t, root, name, text)
		if err := os.Chtimes(path, oldTime, oldTime); err != nil {
			t.Fatal(err)
		}
	}
	write("east/guide.txt", "east")
	write("west/guide.txt", "west")
	store := fakeStore{fingerprints: map[string]string{}}
	sink := &fakeSink{}
	run := localFolderTestWorker(t, dao.TaskTypeSync, store, sink, &fakeDeleter{})
	localFolderRequireDone(t, run())
	if len(sink.calls) != 2 {
		t.Fatalf("first sync emitted %d files, want the two files in tenant-1", len(sink.calls))
	}
	ids := map[string]string{}
	want := map[string]string{"east/guide.txt": "east", "west/guide.txt": "west"}
	for _, input := range sink.calls {
		doc := input.SourceDocument
		path := doc.SemanticIdentifier
		content, ok := want[path]
		if !ok || string(doc.Blob) != content || doc.Fingerprint == "" {
			t.Fatalf("first sync: path %q, bytes %q, fingerprint %q", path, doc.Blob, doc.Fingerprint)
		}
		ids[path] = input.DocumentID
		store.fingerprints[input.DocumentID] = doc.Fingerprint
	}
	if len(ids) != 2 || ids["east/guide.txt"] == ids["west/guide.txt"] {
		t.Fatalf("nested files with the same name share an identity: %v", ids)
	}
	localFolderRequireDone(t, run())
	if len(sink.calls) != 2 {
		t.Fatalf("unmodified poll produced %d additional writes", len(sink.calls)-2)
	}
	write("west/guide.txt", "WEST")
	write("archived.txt", "restored")
	localFolderRequireDone(t, run())
	if len(sink.calls) != 4 {
		t.Fatalf("replacement and backdated addition produced %d writes, want 2", len(sink.calls)-2)
	}
	changes := map[string]service.DocumentUpsertInput{}
	for _, input := range sink.calls[2:] {
		changes[string(input.SourceDocument.Blob)] = input
	}
	revision, added := changes["WEST"], changes["restored"]
	if revision.DocumentID != ids["west/guide.txt"] || revision.SourceDocument.Fingerprint == store.fingerprints[revision.DocumentID] {
		t.Fatalf("replacement did not update the original identity with a new fingerprint: %+v", revision)
	}
	if added.DocumentID == "" || added.DocumentID == revision.DocumentID || added.DocumentID == ids["east/guide.txt"] {
		t.Fatalf("restored file did not receive an independent identity: %q", added.DocumentID)
	}
}

func TestLocalFolderWorkerPrunesOnlyCompleteExports(t *testing.T) {
	docID := func(name string) string {
		return service.Hash128("local-kb:local-connector:local_folder:manuals:" + name)
	}
	keep, stale := docID("keep.txt"), docID("removed.txt")
	for _, tt := range []struct {
		name   string
		marker string
		keep   bool
		want   []string
	}{
		{"one file remains", "manuals", true, []string{stale}},
		{"confirmed empty", "manuals", false, []string{keep, stale}},
		{"mount absent", "", false, nil},
		{"different mount", "other", false, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			root := localFolderTestExport(t)
			if tt.marker == "" {
				if err := os.Remove(filepath.Join(root, ".ragflow-source")); err != nil {
					t.Fatal(err)
				}
			} else {
				localFolderTestWrite(t, root, ".ragflow-source", tt.marker+"\n")
			}
			if tt.keep {
				localFolderTestWrite(t, root, "keep.txt", "retained")
			}
			store := fakeStore{ids: map[string]struct{}{keep: {}, stale: {}}}
			deleter := &fakeDeleter{}
			run := localFolderTestWorker(t, dao.TaskTypePrune, store, &fakeSink{}, deleter)
			result := run()
			if tt.want == nil {
				if result.Status == dao.SyncStatusDone || result.ErrorCount == 0 {
					t.Fatalf("incomplete scan reported success: %+v", result)
				}
			} else {
				localFolderRequireDone(t, result)
			}
			slices.Sort(tt.want)
			slices.Sort(deleter.deleted)
			if !slices.Equal(deleter.deleted, tt.want) {
				t.Fatalf("deleted %v, want %v", deleter.deleted, tt.want)
			}
		})
	}
}

func TestLocalFolderWorkerHonorsPruneOptOutAfterScheduling(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config entity.ConnectorConfig
	}{
		{"disabled", entity.ConnectorConfig{"root_alias": "manuals", "sync_deleted_files": false}},
		{"omitted", entity.ConnectorConfig{"root_alias": "manuals"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			localFolderTestExport(t) // The marked export is empty, so an enabled prune would delete the row.
			store := fakeStore{ids: map[string]struct{}{"previously-indexed": {}}}
			deleter := &fakeDeleter{}
			run := localFolderTestWorker(t, dao.TaskTypePrune, store, &fakeSink{}, deleter)
			db := dao.GetDB()
			// The task was queued while deletion was enabled. Change only its connector's saved config.
			if err := db.Model(&entity.Connector{}).Where("id = ?", "local-connector").Update("config", tc.config).Error; err != nil {
				t.Fatal(err)
			}
			localFolderRequireDone(t, run())
			if len(deleter.deleted) != 0 {
				t.Fatalf("queued prune deleted %v after opt-out", deleter.deleted)
			}
			var scheduled int64
			if err := db.Model(&entity.SyncLogs{}).Where("connector_id = ? AND task_type = ? AND status = ?",
				"local-connector", dao.TaskTypePrune, dao.SyncStatusSchedule).Count(&scheduled).Error; err != nil {
				t.Fatal(err)
			}
			if scheduled != 0 {
				t.Fatalf("queued %d more prune tasks after opt-out", scheduled)
			}
		})
	}
}

func TestLocalFolderWorkerRejectsForeignDataset(t *testing.T) {
	localFolderTestExport(t)
	registry := connector.NewRegistry()
	connector.RegisterBuiltIns(registry)
	task := dao.SyncTaskContext{
		Connector:     entity.Connector{Source: connector.LocalFolderSource, TenantID: "tenant-1", Config: entity.ConnectorConfig{"root_alias": "manuals"}},
		Knowledgebase: entity.Knowledgebase{TenantID: "tenant-2"},
	}
	if _, err := registry.Open(t.Context(), task); err == nil {
		t.Fatal("worker opened a mounted export for another tenant's dataset")
	}
}
