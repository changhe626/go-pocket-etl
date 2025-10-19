package json

import (
	"io/ioutil"
	"os"
	"reflect"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func createTempJSON(t *testing.T, content string) string {
	t.Helper()
	tmpfile, err := ioutil.TempFile("", "test_*.json")
	if err != nil {
		t.Fatalf("Failed to create temp file: %v", err)
	}

	if _, err := tmpfile.Write([]byte(content)); err != nil {
		t.Fatalf("Failed to write to temp file: %v", err)
	}
	if err := tmpfile.Close(); err != nil {
		t.Fatalf("Failed to close temp file: %v", err)
	}

	t.Cleanup(func() { os.Remove(tmpfile.Name()) })

	return tmpfile.Name()
}

func TestJSONSource(t *testing.T) {
	jsonContent := `[
  {"id": 1, "name": "Alice", "email": "alice@example.com"},
  {"id": 2, "name": "Bob", "email": "bob@example.com"}
]`
	filePath := createTempJSON(t, jsonContent)

	s := NewSource()
	config := map[string]interface{}{
		"file_path": filePath,
	}

	if err := s.Open(config); err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	defer s.Close()

	var records []core.Record
	for {
		record, err := s.Read()
		if err != nil {
			if err.Error() == "EOF" { // Simple EOF check for testing
				break
			}
			t.Fatalf("Read() failed: %v", err)
		}
		records = append(records, record)
	}

	// Note: encoding/json decodes numbers into float64 by default.
	expectedRecords := []core.Record{
		{"id": float64(1), "name": "Alice", "email": "alice@example.com"},
		{"id": float64(2), "name": "Bob", "email": "bob@example.com"},
	}

	if len(records) != len(expectedRecords) {
		t.Fatalf("Expected %d records, but got %d", len(expectedRecords), len(records))
	}

	if !reflect.DeepEqual(records, expectedRecords) {
		t.Errorf("Records do not match expected.\nExpected: %v\nGot:      %v", expectedRecords, records)
	}
}

func TestJSONSource_InvalidJSON(t *testing.T) {
	// Test with a json file that is not an array
	jsonContent := `{"id": 1, "name": "Alice"}`
	filePath := createTempJSON(t, jsonContent)

	s := NewSource()
	config := map[string]interface{}{
		"file_path": filePath,
	}

	err := s.Open(config)
	if err == nil {
		t.Errorf("Expected an error when opening a non-array JSON, but got nil")
		s.Close()
	}
}
