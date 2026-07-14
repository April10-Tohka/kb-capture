package compensate

import (
	"testing"

	"kb-capture/internal/repo"
)

func TestSyncEventFor(t *testing.T) {
	cases := []struct {
		name     string
		feishu   repo.SyncStatus
		obsidian repo.SyncStatus
		wantF    bool
		wantO    bool
	}{
		{"both failed", repo.SyncStatusFailed, repo.SyncStatusFailed, true, true},
		{"only feishu failed", repo.SyncStatusFailed, repo.SyncStatusSuccess, true, false},
		{"only obsidian failed", repo.SyncStatusSuccess, repo.SyncStatusFailed, false, true},
		{"both success (no-op)", repo.SyncStatusSuccess, repo.SyncStatusSuccess, false, false},
		{"both pending (should not be selected)", repo.SyncStatusPending, repo.SyncStatusPending, false, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ev := syncEventFor(c.feishu, c.obsidian)
			if ev.ReSyncFeishu != c.wantF {
				t.Errorf("ReSyncFeishu = %v, want %v", ev.ReSyncFeishu, c.wantF)
			}
			if ev.ReSyncObsidian != c.wantO {
				t.Errorf("ReSyncObsidian = %v, want %v", ev.ReSyncObsidian, c.wantO)
			}
		})
	}
}
