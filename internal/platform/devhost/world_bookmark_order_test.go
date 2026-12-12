package devhost

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestFixtureWorldBookmarkOrder(t *testing.T) {
	for _, tc := range []struct {
		name, mode                       string
		history, bookmark, viewer, valid bool
	}{
		{"absent", "", true, true, false, true},
		{"commit", `"commit"`, true, true, true, true},
		{"null", "null", true, true, true, false},
		{"empty", `""`, true, true, true, false},
		{"unknown", `"timestamp"`, true, true, true, false},
		{"wrong_type", "true", true, true, true, false},
		{"no_history", `"commit"`, false, true, true, false},
		{"no_bookmark", `"commit"`, true, false, true, false},
		{"no_viewer", `"commit"`, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := fixtureWithAllRoles(t)
			doc.AllowWorldHistory, doc.AllowWorldBookmark = tc.history, tc.bookmark
			doc.WorldBookmarkOrder = []byte(tc.mode)
			if tc.viewer {
				doc.WorldHistoryViewer = &worldHistoryViewerJSON{Bearer: fixtureWithAllRoles(t).Bearer, Actor: "bookmark-viewer"}
			}
			bytes, err := json.Marshal(doc)
			file := filepath.Join(t.TempDir(), "fixture.json")
			if err != nil || os.WriteFile(file, bytes, 0600) != nil {
				t.Fatal("write owner-only fixture")
			}
			fixture, err := loadFixture(file)
			if tc.valid {
				if err != nil || fixture.worldBookmarkCommitOrder != (tc.mode == `"commit"`) {
					t.Fatalf("wrong profile: %v", err)
				}
			} else if err != errFixture {
				t.Fatalf("invalid profile passed: %v", err)
			}
		})
	}
}
