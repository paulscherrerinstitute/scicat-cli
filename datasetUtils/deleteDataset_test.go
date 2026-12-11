package datasetUtils

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestValidateDeletionCode(t *testing.T) {
	tests := map[string]bool{
		"OBSOLETED": true, "EXPIRED": true, "REMOVED": true,
		"": false, "obsoleted": false, "OTHER": false, " EXPIRED": false,
	}
	for code, ok := range tests {
		err := ValidateDeletionCode(code)
		if ok && err != nil {
			t.Errorf("%q: unexpected error %v", code, err)
		}
		if !ok && err == nil {
			t.Errorf("%q: expected error", code)
		}
	}
}

func TestValidateDeletionCodeRequired(t *testing.T) {
	err := ValidateDeletionCode("")
	if err == nil || !strings.Contains(err.Error(), "required") {
		t.Errorf("expected a 'required' error, got %v", err)
	}
}

func TestDeleteDataset(t *testing.T) {
	user := map[string]string{"mail": "test@example.com", "username": "archiveManager", "accessToken": "tok"}

	for _, tt := range []struct {
		name, message string
		wantParams    map[string]interface{}
	}{
		{"with message", "old data", map[string]interface{}{"username": "archiveManager", "deletionCode": "EXPIRED", "deletionMessage": "old data"}},
		{"without message", "", map[string]interface{}{"username": "archiveManager", "deletionCode": "EXPIRED"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var got map[string]interface{}
			client := &http.Client{Transport: &MockTransport{RoundTripFunc: func(req *http.Request) (*http.Response, error) {
				if req.Method != http.MethodPost || req.URL.Path != "/Jobs" {
					t.Fatalf("unexpected request %s %s", req.Method, req.URL)
				}
				body, _ := io.ReadAll(req.Body)
				json.Unmarshal(body, &got)
				return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewBufferString(`{"id":"j1"}`))}, nil
			}}}
			id, err := DeleteDataset(client, "http://mockserver", "pid1", user, true, "EXPIRED", tt.message)
			if err != nil {
				t.Fatal(err)
			}
			if id != "j1" {
				t.Errorf("job id = %q", id)
			}
			if got["type"] != "delete" || got["emailJobInitiator"] != "test@example.com" || got["jobStatusMessage"] != "jobSubmitted" {
				t.Errorf("unexpected body: %v", got)
			}
			if !reflect.DeepEqual(got["jobParams"], tt.wantParams) {
				t.Errorf("jobParams = %v, want %v", got["jobParams"], tt.wantParams)
			}
			wantList := []interface{}{map[string]interface{}{"pid": "pid1", "files": []interface{}{}}}
			if !reflect.DeepEqual(got["datasetList"], wantList) {
				t.Errorf("datasetList = %v", got["datasetList"])
			}
			if _, ok := got["creationTime"]; !ok {
				t.Error("creationTime missing")
			}
		})
	}
}
