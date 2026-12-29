//go:build cgo

package upgrades

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"go.mau.fi/util/dbutil"
)

func TestWASAUpgradeReusesExistingColumnAndRestoresMissingIndex(t *testing.T) {
	ctx := t.Context()
	sqlDB, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "legacy.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	_, err = sqlDB.ExecContext(ctx, `CREATE TABLE whatsmeow_sender_keys (our_jid TEXT, sender_id TEXT);
        CREATE TABLE whatsmeow_chat_settings (wasa_root_secret_id TEXT NOT NULL DEFAULT '');
        INSERT INTO whatsmeow_chat_settings (wasa_root_secret_id) VALUES ('existing-root');`)
	if err != nil {
		t.Fatal(err)
	}
	db, err := dbutil.NewWithDB(sqlDB, "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err = db.DoTxn(ctx, nil, func(txCtx context.Context) error {
			return upgradeWASARootSecret(txCtx, db)
		}); err != nil {
			t.Fatal(err)
		}
	}
	var secretID string
	if err = sqlDB.QueryRowContext(ctx, "SELECT wasa_root_secret_id FROM whatsmeow_chat_settings").Scan(&secretID); err != nil || secretID != "existing-root" {
		t.Fatalf("existing root secret ID = %q, err = %v", secretID, err)
	}
	var indexCount int
	if err = sqlDB.QueryRowContext(ctx, "SELECT COUNT(*) FROM pragma_index_info('whatsmeow_sender_keys_sender_idx') WHERE name IN ('our_jid', 'sender_id')").Scan(&indexCount); err != nil || indexCount != 2 {
		t.Fatalf("index columns = %d, err = %v", indexCount, err)
	}
}
