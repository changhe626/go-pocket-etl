package stdout

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

// captureOutput is a helper function to capture everything written to stdout during a function call.
func captureOutput(t *testing.T, f func()) string {
	t.Helper()

	originalStdout := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("Failed to create pipe: %v", err)
	}
	os.Stdout = w

	t.Cleanup(func() {
		os.Stdout = originalStdout
		w.Close()
		r.Close()
	})

	f()

	w.Close()

	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatalf("Failed to read from pipe: %v", err)
	}

	return buf.String()
}

func TestStdoutSink(t *testing.T) {
	s := NewSink()
	if err := s.Open(map[string]interface{}{}); err != nil {
		t.Fatalf("Open() failed: %v", err)
	}

	inputRecords := []core.Record{
		{"id": 1, "name": "Alice", "is_active": true},
		{"id": 2, "name": "Bob", "is_active": false},
	}

	output := captureOutput(t, func() {
		if err := s.Write(inputRecords); err != nil {
			t.Errorf("Write() returned an unexpected error: %v", err)
		}
	})

	decoder := json.NewDecoder(bytes.NewReader([]byte(output)))

	var decodedRecords []core.Record
	for {
		var r core.Record
		if err := decoder.Decode(&r); err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("Failed to decode captured output: %v", err)
		}
		decodedRecords = append(decodedRecords, r)
	}

	expectedRecords := []core.Record{
		{"id": float64(1), "name": "Alice", "is_active": true},
		{"id": float64(2), "name": "Bob", "is_active": false},
	}

	if !reflect.DeepEqual(decodedRecords, expectedRecords) {
		t.Errorf("Decoded output does not match expected records.\nExpected: %v\nGot:      %v", expectedRecords, decodedRecords)
	}
}
