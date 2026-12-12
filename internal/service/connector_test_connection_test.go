package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"ragflow/internal/common"
	"ragflow/internal/entity"
	"ragflow/internal/permission"
	syncerconnector "ragflow/internal/syncer/connector"
	connectormock "ragflow/internal/syncer/connector/mock"
)

func TestLocalFolderConnectorSettingsUseTheActiveTenant(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatal(err)
	}
	allowed := map[string]string{"manuals": t.TempDir(), "archive": t.TempDir()}
	for alias, dir := range allowed {
		if err := os.WriteFile(filepath.Join(dir, ".ragflow-source"), []byte(alias+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	exports, err := json.Marshal(map[string]map[string]string{"team-a": allowed})
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("RAGFLOW_LOCAL_FOLDER_ROOTS", string(exports))
	svc := NewConnectorService()
	ctxA := serviceTestContext(t, "member", "team-a")
	ctxB := serviceTestContext(t, "member", "team-b")
	config := entity.JSONMap{"root_alias": "manuals", "sync_deleted_files": false}
	paddedSource := " " + syncerconnector.LocalFolderSource + " "
	request := entity.JSONMap{"source": paddedSource, "config": config}
	create := &CreateConnectorRequest{Name: "Manuals", Source: paddedSource, Config: config}
	var valErr *syncerconnector.ConnectorValidationError
	if _, err := svc.CreateConnector(ctxA, &CreateConnectorRequest{
		Name: "Invalid", Source: paddedSource, Config: entity.JSONMap{"root_alias": allowed["manuals"]},
	}); !errors.As(err, &valErr) {
		t.Fatalf("padded source bypassed alias validation: %v", err)
	}

	if err := svc.TestConnector(ctxA, "local_folder", request); err != nil {
		t.Fatalf("test unsaved settings: %v", err)
	}
	saved, err := svc.CreateConnector(ctxA, create)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if saved.Source != syncerconnector.LocalFolderSource {
		t.Fatalf("stored source = %q", saved.Source)
	}
	if len(saved.Config) != 2 || saved.Config["root_alias"] != "manuals" || saved.Config["sync_deleted_files"] != false {
		t.Fatalf("stored config = %#v", saved.Config)
	}
	if err := svc.TestConnector(ctxA, saved.ID, nil); err != nil {
		t.Fatalf("test saved settings: %v", err)
	}

	if _, err := svc.CreateConnector(ctxB, create); !errors.As(err, &valErr) {
		t.Fatalf("create with another tenant's alias: %v", err)
	}
	if err := svc.TestConnector(ctxB, "local_folder", request); !errors.As(err, &valErr) {
		t.Fatalf("test with another tenant's alias: %v", err)
	}
	if err := svc.TestConnector(ctxB, saved.ID, nil); !isAccessDeniedOrHidden(err) && !errors.Is(err, ErrConnectorNotFound) {
		t.Fatalf("test saved connector in a different tenant: %v", err)
	}
	if _, _, err := svc.UpdateConnector(ctxB, saved.ID, &UpdateConnectorRequest{Config: config}); err == nil {
		t.Fatal("updated a saved connector from a different tenant")
	}
	if _, code, err := svc.UpdateConnector(ctxA, saved.ID, &UpdateConnectorRequest{Config: entity.JSONMap{"root_alias": allowed["manuals"]}}); !errors.As(err, &valErr) || code != common.CodeDataError {
		t.Fatalf("update with a path: code=%v err=%v", code, err)
	}
	for _, sameAlias := range []entity.JSONMap{
		{"root_alias": "manuals", "sync_deleted_files": true},
		{"root_alias": "manuals"},
		{"root_alias": "manuals", "sync_deleted_files": false},
	} {
		updated, code, err := svc.UpdateConnector(ctxA, saved.ID, &UpdateConnectorRequest{Config: sameAlias})
		if err != nil || code != common.CodeSuccess {
			t.Fatalf("update deletion policy: code=%v err=%v", code, err)
		}
		if len(updated.Config) != len(sameAlias) || updated.Config["root_alias"] != "manuals" || updated.Config["sync_deleted_files"] != sameAlias["sync_deleted_files"] {
			t.Fatalf("stored deletion policy = %#v, submitted %#v", updated.Config, sameAlias)
		}
	}
	archive := entity.JSONMap{"root_alias": "archive", "sync_deleted_files": true}
	if err := svc.TestConnector(ctxA, "local_folder", entity.JSONMap{"source": syncerconnector.LocalFolderSource, "config": archive}); err != nil {
		t.Fatalf("verify alternate export: %v", err)
	}
	if _, code, err := svc.UpdateConnector(ctxA, saved.ID, &UpdateConnectorRequest{Config: archive}); !errors.As(err, &valErr) || code != common.CodeDataError {
		t.Fatalf("retarget saved connector: code=%v err=%v", code, err)
	}
	current, err := svc.GetConnector(ctxA, saved.ID)
	if err != nil || current.Config["root_alias"] != "manuals" || current.Config["sync_deleted_files"] != false {
		t.Fatalf("rejected update changed the stored settings: connector=%#v err=%v", current, err)
	}
}

func TestLocalFolderRebuildChecksMountBeforeCleanup(t *testing.T) {
	markedRoot := func(alias string) string {
		t.Helper()
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, ".ragflow-source"), []byte(alias+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		return root
	}
	for _, tc := range []struct {
		name  string
		root  string
		ready bool
	}{
		{"missing directory", filepath.Join(t.TempDir(), "missing"), false},
		{"missing marker", t.TempDir(), false},
		{"wrong marker", markedRoot("archive"), false},
		{"valid empty export", markedRoot("manuals"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := setupServiceTestDB(t)
			pushServiceDB(t, db)
			seedRebuildableConnector(t, db)
			exports, err := json.Marshal(map[string]map[string]string{"user-1": {"manuals": tc.root}})
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("RAGFLOW_LOCAL_FOLDER_ROOTS", string(exports))
			const source = syncerconnector.LocalFolderSource
			if err := db.Model(&entity.Connector{}).Where("id = ?", "conn-1").Updates(map[string]any{
				"source": source, "config": entity.ConnectorConfig{"root_alias": "manuals", "sync_deleted_files": false},
			}).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Model(&entity.Document{}).Where("kb_id = ?", "kb-1").Update("source_type", SourceType(source, "conn-1")).Error; err != nil {
				t.Fatal(err)
			}

			recording := &rebuildChunkEngine{}
			useRebuildChunkEngine(t, recording)
			publisher := &fakeSyncerTaskPublisher{}
			previous := getSyncerTaskPublisher
			getSyncerTaskPublisher = func() (syncTaskPublisher, bool) { return publisher, true }
			t.Cleanup(func() { getSyncerTaskPublisher = previous })

			ctx := serviceTestContext(t, "user-1", "user-1")
			ok, code, err := NewConnectorService().RebuildConnector(ctx, "conn-1", "kb-1")
			if tc.ready {
				if !ok || code != common.CodeSuccess || err != nil {
					t.Fatalf("rebuild of a marked export = %v/%v/%v", ok, code, err)
				}
				if len(recording.filters) != 2 || len(publisher.taskIDs) != 1 {
					t.Fatalf("expected two chunk deletions and one sync, got %v and %v", recording.filters, publisher.taskIDs)
				}
				return
			}

			var valErr *syncerconnector.ConnectorValidationError
			if ok || code != common.CodeDataError || !errors.As(err, &valErr) {
				t.Fatalf("rebuild of an unavailable export = %v/%v/%v", ok, code, err)
			}
			if len(recording.filters) != 0 || len(publisher.taskIDs) != 0 {
				t.Fatalf("unexpected chunk deletions or scheduled tasks: %v, %v", recording.filters, publisher.taskIDs)
			}
			for _, model := range []any{&entity.Document{}, &entity.Task{}} {
				var count int64
				if err := db.Model(model).Count(&count).Error; err != nil {
					t.Fatal(err)
				}
				if count != 2 {
					t.Fatalf("got %d %T rows after rejected rebuild, want both", count, model)
				}
			}
		})
	}
}

func TestConnectorServiceTestConnectorUsesRequestConfig(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}
	if err := db.Create(&entity.Connector{
		ID:        "conn-1",
		TenantID:  "tenant-1",
		Name:      "conn-1",
		Source:    "mock",
		InputType: "poll",
		Config:    entity.ConnectorConfig{"from": "stored"},
		Status:    "0",
	}).Error; err != nil {
		t.Fatalf("insert connector: %v", err)
	}

	var capturedConfig map[string]any
	registry := syncerconnector.NewRegistry()
	registry.RegisterConfigFactory("mock", func(config map[string]any) (syncerconnector.Connector, error) {
		capturedConfig = config
		return &connectormock.Connector{}, nil
	})
	svc := NewConnectorService()
	svc.connectorRegistry = registry

	request := entity.JSONMap{
		"source": "mock",
		"config": entity.JSONMap{"from": "request"},
	}
	if err := svc.TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "conn-1", request); err != nil {
		t.Fatalf("TestConnector failed: %v", err)
	}
	if capturedConfig["from"] != "request" {
		t.Fatalf("config = %v, want request config", capturedConfig)
	}
}

func TestConnectorServiceTestConnectorAllowsUnsavedConnectorWithSource(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}

	registry := syncerconnector.NewRegistry()
	registry.RegisterConfigFactory("mock", func(config map[string]any) (syncerconnector.Connector, error) {
		return &connectormock.Connector{}, nil
	})
	svc := NewConnectorService()
	svc.connectorRegistry = registry

	err := svc.TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "missing", entity.JSONMap{
		"source": "mock",
		"config": entity.JSONMap{"ok": true},
	})
	if err != nil {
		t.Fatalf("TestConnector failed: %v", err)
	}
}

func TestConnectorServiceTestConnectorSurfacesRawValidationError(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}

	registry := syncerconnector.NewRegistry()
	registry.RegisterConfigFactory("mock", func(config map[string]any) (syncerconnector.Connector, error) {
		return &connectormock.Connector{ValidateConnectorSettingErr: errors.New("raw validation failure")}, nil
	})
	svc := NewConnectorService()
	svc.connectorRegistry = registry

	err := svc.TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "missing", entity.JSONMap{
		"source": "mock",
		"config": entity.JSONMap{"ok": true},
	})
	var valErr *syncerconnector.ConnectorValidationError
	if !errors.As(err, &valErr) || !strings.Contains(valErr.Message, "raw validation failure") {
		t.Fatalf("error = %v, want *ConnectorValidationError with raw message", err)
	}
}

func TestConnectorServiceTestConnectorRejectsMissingConfigForMissingConnector(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}

	err := NewConnectorService().TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "missing", nil)
	if !errors.Is(err, ErrConnectorNotFound) {
		t.Fatalf("error = %v, want ErrConnectorNotFound", err)
	}
}

func TestConnectorServiceTestConnectorRejectsUnauthorizedConnector(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}
	if err := db.Create(&entity.Connector{
		ID:        "conn-1",
		TenantID:  "tenant-1",
		Name:      "conn-1",
		Source:    "mock",
		InputType: "poll",
		Config:    entity.ConnectorConfig{"ok": true},
		Status:    "0",
	}).Error; err != nil {
		t.Fatalf("insert connector: %v", err)
	}

	err := NewConnectorService().TestConnector(serviceTestContext(t, "user-2", "user-2"), "conn-1", entity.JSONMap{
		"source": "mock",
		"config": entity.JSONMap{"ok": true},
	})
	if !errors.Is(err, ErrConnectorNotFound) && !errors.Is(err, permission.ErrPermissionDenied) {
		t.Fatalf("error = %v, want hidden connector not found", err)
	}
}

func TestConnectorServiceTestConnectorRejectsUnsupportedSource(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}

	err := NewConnectorService().TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "missing", entity.JSONMap{
		"source": "unknown",
		"config": entity.JSONMap{"ok": true},
	})
	if !errors.Is(err, ErrConnectorSourceNotImplemented) || !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("error = %v, want source not implemented", err)
	}
}

func TestConnectorServiceTestConnectorRejectsConnectorWithoutValidator(t *testing.T) {
	db := setupServiceTestDB(t)
	pushServiceDB(t, db)
	if err := db.AutoMigrate(&entity.Connector{}, &entity.UserTenant{}); err != nil {
		t.Fatalf("migrate connector tables: %v", err)
	}

	registry := syncerconnector.NewRegistry()
	registry.RegisterConfigFactory("plain", func(config map[string]any) (syncerconnector.Connector, error) {
		return plainConnector{}, nil
	})
	svc := NewConnectorService()
	svc.connectorRegistry = registry

	err := svc.TestConnector(serviceTestContext(t, "tenant-1", "tenant-1"), "missing", entity.JSONMap{
		"source": "plain",
		"config": entity.JSONMap{"ok": true},
	})
	if !errors.Is(err, ErrConnectorTestUnsupported) {
		t.Fatalf("error = %v, want ErrConnectorTestUnsupported", err)
	}
}

type plainConnector struct{}

func (plainConnector) Validate(context.Context) error { return nil }

func (plainConnector) OpenSync(context.Context, syncerconnector.SyncRequest) (syncerconnector.SyncSession, error) {
	return nil, nil
}

func (plainConnector) OpenPrune(context.Context, syncerconnector.PruneRequest) (syncerconnector.PruneSession, error) {
	return nil, nil
}
