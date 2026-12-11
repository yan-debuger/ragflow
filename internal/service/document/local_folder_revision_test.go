package document

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"ragflow/internal/dao"
	"ragflow/internal/service"
	"ragflow/internal/syncer/connector"
)

func TestLocalFolderRevisionPreservesDocumentLabels(t *testing.T) {
	svc, db, storage, input := setupSyncDocumentTest(t, false)
	engine := newMetadataDocEngine(nil, map[string]string{})
	svc.docEngine = engine
	svc.metadataSvc = service.NewMetadataServiceForTest(dao.NewKnowledgebaseDAO(), engine)
	input.TaskContext.Connector.ID = "folder-1"
	input.SourceType = service.SourceType(connector.LocalFolderSource, input.TaskContext.Connector.ID)
	kb := input.TaskContext.Knowledgebase

	root := t.TempDir()
	exports, err := json.Marshal(map[string]map[string]string{kb.TenantID: {"manuals": root}})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAGFLOW_LOCAL_FOLDER_ROOTS", string(exports))
	if err := os.WriteFile(filepath.Join(root, ".ragflow-source"), []byte("manuals\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := connector.NewLocalFolderConnector(kb.TenantID, map[string]any{"root_alias": "manuals"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	resolver := service.NewDocumentIDResolver(service.NewGormDocumentStore())
	publish := func(body, wantAction string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(root, "policy.txt"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		session, err := source.OpenSync(ctx, connector.SyncRequest{})
		if err != nil {
			t.Fatal(err)
		}
		defer session.Close()
		batch, err := session.NextBatch(ctx)
		if err != nil || len(batch.Documents) != 1 {
			t.Fatalf("scan emitted %d documents: %v", len(batch.Documents), err)
		}
		doc := batch.Documents[0]
		if doc.FetchRef != nil {
			doc.Blob, err = session.(connector.Fetcher).Fetch(ctx, *doc.FetchRef)
			if err != nil {
				t.Fatal(err)
			}
		}
		if string(doc.Blob) != body {
			t.Fatalf("mounted file returned %q, want %q", doc.Blob, body)
		}
		id, err := resolver.Resolve(ctx, kb.ID, input.TaskContext.Connector.ID, input.SourceType, doc.SourceID)
		if err != nil {
			t.Fatal(err)
		}
		input.SourceDocument, input.DocumentID = doc, id.DocID
		result, err := svc.Upsert(ctx, input)
		if err != nil || result.Action != wantAction {
			t.Fatalf("Upsert action = %q, want %q: %v", result.Action, wantAction, err)
		}
		assertSyncDocumentState(t, db, storage, input, doc.Fingerprint)
		return id.DocID
	}

	id := publish("revision 1", service.DocumentActionAdded)
	if err := svc.SetDocumentMetadata(ctx, id, map[string]any{"review_state": "approved"}); err != nil {
		t.Fatal(err)
	}
	if got := publish("revision 2", service.DocumentActionUpdated); got != id {
		t.Fatalf("document ID changed from %s to %s after a content edit", id, got)
	}
	meta, err := svc.GetDocumentMetadataByID(ctx, id)
	if err != nil || meta["review_state"] != "approved" {
		t.Fatalf("metadata after syncing revised content = %v, error %v", meta, err)
	}
}
