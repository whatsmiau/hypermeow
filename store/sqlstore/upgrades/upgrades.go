// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package upgrades

import (
	"context"
	"embed"

	"go.mau.fi/util/dbutil"
)

//go:embed *.sql
var upgrades embed.FS

var Table = dbutil.BuildUpgradeTable().WithFS(upgrades).
	WithRaw(18, 19, 8, "Remember the active WASA root secret per bot", dbutil.TxnModeOn, upgradeWASARootSecret).
	Finish()

func upgradeWASARootSecret(ctx context.Context, db *dbutil.Database) error {
	// Some existing stores used version 16 for the WASA column. Restore the
	// sender-key index they missed before merging the two upgrade histories.
	if _, err := db.Exec(ctx, "CREATE INDEX IF NOT EXISTS whatsmeow_sender_keys_sender_idx ON whatsmeow_sender_keys (our_jid, sender_id)"); err != nil {
		return err
	}
	if db.Dialect == dbutil.Postgres {
		_, err := db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN IF NOT EXISTS wasa_root_secret_id TEXT NOT NULL DEFAULT ''")
		return err
	}
	exists, err := db.ColumnExists(ctx, "whatsmeow_chat_settings", "wasa_root_secret_id")
	if err != nil || exists {
		return err
	}
	_, err = db.Exec(ctx, "ALTER TABLE whatsmeow_chat_settings ADD COLUMN wasa_root_secret_id TEXT NOT NULL DEFAULT ''")
	return err
}
