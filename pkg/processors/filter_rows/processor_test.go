package filter_rows

import (
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func TestFilterRowsProcessor(t *testing.T) {
	testCases := []struct {
		name           string
		config         map[string]interface{}
		input          core.Record
		expectFiltered bool // true if the record should be filtered out (return nil)
		expectErr      bool // true if an error is expected
	}{
		{
			name: "Numeric Greater Than - Match",
			config: map[string]interface{}{"column": "age", "operator": ">", "value": 30},
			input:  core.Record{"age": 40, "name": "Alice"},
			expectFiltered: false,
		},
		{
			name: "Numeric Greater Than - No Match",
			config: map[string]interface{}{"column": "age", "operator": ">", "value": 30},
			input:  core.Record{"age": 20, "name": "Bob"},
			expectFiltered: true,
		},
		{
			name: "Numeric Equal - Match",
			config: map[string]interface{}{"column": "age", "operator": "==", "value": 30},
			input:  core.Record{"age": 30, "name": "Charlie"},
			expectFiltered: false,
		},
		{
			name: "String Equal - Match",
			config: map[string]interface{}{"column": "status", "operator": "==", "value": "active"},
			input:  core.Record{"status": "active", "name": "David"},
			expectFiltered: false,
		},
		{
			name: "String Equal - No Match",
			config: map[string]interface{}{"column": "status", "operator": "==", "value": "active"},
			input:  core.Record{"status": "inactive", "name": "Eve"},
			expectFiltered: true,
		},
		{
			name: "String Not Equal - Match",
			config: map[string]interface{}{"column": "status", "operator": "!=", "value": "archived"},
			input:  core.Record{"status": "active", "name": "Frank"},
			expectFiltered: false,
		},
		{
			name: "Column Not Found",
			config: map[string]interface{}{"column": "non_existent", "operator": "==", "value": "any"},
			input:  core.Record{"name": "Grace"},
			expectFiltered: true, // If column doesn't exist, it should be filtered
		},
		{
			name: "Type Mismatch Error",
			config: map[string]interface{}{"column": "name", "operator": ">", "value": "any"},
			input:  core.Record{"name": "Heidi"},
			expectErr: true, // Cannot use > operator for string comparison in our implementation
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProcessor()
			if err := p.Open(tc.config); err != nil {
				t.Fatalf("Failed to open processor: %v", err)
			}

			output, err := p.Process(tc.input)

			if tc.expectErr {
				if err == nil {
					t.Errorf("Expected an error, but got none")
				}
				return // Test case is done if we expected an error
			} else if err != nil {
				t.Fatalf("Process() returned an unexpected error: %v", err)
			}

			filtered := output == nil
			if filtered != tc.expectFiltered {
				t.Errorf("Record filtering result is incorrect. Expected filtered: %v, Got filtered: %v", tc.expectFiltered, filtered)
			}
		})
	}
}
