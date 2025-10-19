package csv

import (
	"io"
	"io/ioutil"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

// createTempCSV 是一个测试辅助函数，用于创建一个包含指定内容的临时CSV文件。
func createTempCSV(t *testing.T, content string) string {
	t.Helper()
	tmpfile, err := ioutil.TempFile("", "test_*.csv")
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

func TestCSVSource_WithHeader(t *testing.T) {
	// 使用 strings.Join 和正确的换行符 "\n" 来创建 CSV 内容
	csvLines := []string{
		"id,name,email",
		"1,Alice,alice@example.com",
		"2,Bob,bob@example.com",
	}
	csvContent := strings.Join(csvLines, "\n")
	filePath := createTempCSV(t, csvContent)

	s := NewSource()
	config := map[string]interface{}{
		"file_path":  filePath,
		"has_header": true,
	}

	if err := s.Open(config); err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	defer s.Close()

	var records []core.Record
	for {
		record, err := s.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("Read() failed: %v", err)
		}
		records = append(records, record)
	}

	expectedRecords := []core.Record{
		{"id": "1", "name": "Alice", "email": "alice@example.com"},
		{"id": "2", "name": "Bob", "email": "bob@example.com"},
	}

	if !reflect.DeepEqual(records, expectedRecords) {
		t.Errorf("Records do not match expected.\nExpected: %v\nGot:      %v", expectedRecords, records)
	}
}

func TestCSVSource_NoHeader(t *testing.T) {
	csvLines := []string{
		"1,Alice,alice@example.com",
		"2,Bob,bob@example.com",
	}
	csvContent := strings.Join(csvLines, "\n")
	filePath := createTempCSV(t, csvContent)

	s := NewSource()
	config := map[string]interface{}{
		"file_path":  filePath,
		"has_header": false,
	}

	if err := s.Open(config); err != nil {
		t.Fatalf("Open() failed: %v", err)
	}
	defer s.Close()

	var records []core.Record
	for {
		record, err := s.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("Read() failed: %v", err)
		}
		records = append(records, record)
	}

	expectedRecords := []core.Record{
		{"column_1": "1", "column_2": "Alice", "column_3": "alice@example.com"},
		{"column_1": "2", "column_2": "Bob", "column_3": "bob@example.com"},
	}

	if !reflect.DeepEqual(records, expectedRecords) {
		t.Errorf("Records do not match expected for no-header CSV.\nExpected: %v\nGot:      %v", expectedRecords, records)
	}
}
