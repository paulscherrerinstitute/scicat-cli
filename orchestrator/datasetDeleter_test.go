package orchestrator

import (
	"errors"
	"net/http"
	"testing"
)

func TestDeleteDataset(t *testing.T) {
	archiveManager := map[string]string{"username": "archiveManager", "accessToken": "testToken"}

	mock := func(t *testing.T) *int {
		t.Helper()
		old := deleteDatasetFunc
		t.Cleanup(func() { deleteDatasetFunc = old })
		calls := 0
		deleteDatasetFunc = func(client *http.Client, APIServer string, pid string, user map[string]string, nonInteractive bool, code string, msg string) (string, error) {
			calls++
			return "job1", nil
		}
		return &calls
	}

	t.Run("rejects an invalid code without any call", func(t *testing.T) {
		calls := mock(t)
		for _, code := range []string{"", "BAD"} {
			if err := DeleteDataset(nil, "", archiveManager, "pid", true, code, ""); err == nil {
				t.Errorf("code %q: expected error", code)
			}
		}
		if *calls != 0 {
			t.Errorf("deleteDatasetFunc called %d times", *calls)
		}
	})

	t.Run("rejects non archiveManager users", func(t *testing.T) {
		calls := mock(t)
		if err := DeleteDataset(nil, "", map[string]string{"username": "other"}, "pid", true, "EXPIRED", ""); err == nil {
			t.Fatal("expected error")
		}
		if *calls != 0 {
			t.Error("deleteDatasetFunc should not be called")
		}
	})

	t.Run("passes arguments through", func(t *testing.T) {
		old := deleteDatasetFunc
		t.Cleanup(func() { deleteDatasetFunc = old })
		deleteDatasetFunc = func(client *http.Client, APIServer string, pid string, user map[string]string, nonInteractive bool, code string, msg string) (string, error) {
			if APIServer != "srv" || pid != "pid1" || !nonInteractive || code != "REMOVED" || msg != "why" || user["username"] != "archiveManager" {
				t.Errorf("unexpected args: %s %s %v %s %s", APIServer, pid, nonInteractive, code, msg)
			}
			return "job1", nil
		}
		if err := DeleteDataset(nil, "srv", archiveManager, "pid1", true, "REMOVED", "why"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("returns the submission error", func(t *testing.T) {
		old := deleteDatasetFunc
		t.Cleanup(func() { deleteDatasetFunc = old })
		want := errors.New("boom")
		deleteDatasetFunc = func(*http.Client, string, string, map[string]string, bool, string, string) (string, error) {
			return "", want
		}
		if err := DeleteDataset(nil, "", archiveManager, "pid", true, "EXPIRED", ""); !errors.Is(err, want) {
			t.Errorf("err = %v", err)
		}
	})
}
