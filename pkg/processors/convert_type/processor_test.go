package convert_type

import (
	"reflect"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func TestConvertTypeProcessor(t *testing.T) {
	testCases := []struct {
		name        string
		config      map[string]interface{}
		input       core.Record
		expected    core.Record
		expectErr   bool
	}{
		{
			name:     "String to Integer - Success",
			config:   map[string]interface{}{"column": "id", "type": "integer"},
			input:    core.Record{"id": "123", "name": "Alice"},
			expected: core.Record{"id": int64(123), "name": "Alice"},
		},
		{
			name:     "String to Float - Success",
			config:   map[string]interface{}{"column": "price", "type": "float"},
			input:    core.Record{"price": "99.99", "item": "Book"},
			expected: core.Record{"price": 99.99, "item": "Book"},
		},
		{
			name:     "String to Boolean (true) - Success",
			config:   map[string]interface{}{"column": "is_active", "type": "boolean"},
			input:    core.Record{"is_active": "true", "name": "Bob"},
			expected: core.Record{"is_active": true, "name": "Bob"},
		},
		{
			name:     "String to Boolean (false) - Success",
			config:   map[string]interface{}{"column": "is_active", "type": "bool"}, // Test alias
			input:    core.Record{"is_active": "f", "name": "Charlie"}, // "f" is a valid value for ParseBool
			expected: core.Record{"is_active": false, "name": "Charlie"},
		},
		{
			name:     "String to Integer - Failure",
			config:   map[string]interface{}{"column": "id", "type": "integer"},
			input:    core.Record{"id": "abc", "name": "David"},
			expectErr: true,
		},
		{
			name:     "Column Not Found",
			config:   map[string]interface{}{"column": "non_existent", "type": "integer"},
			input:    core.Record{"id": 123, "name": "Eve"},
			expected: core.Record{"id": 123, "name": "Eve"}, // Record should be unchanged
		},
		{
			name:     "Value is already correct type",
			config:   map[string]interface{}{"column": "id", "type": "integer"},
			input:    core.Record{"id": int64(456), "name": "Frank"},
			expected: core.Record{"id": int64(456), "name": "Frank"},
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
				return
			} else if err != nil {
				t.Fatalf("Process() returned an unexpected error: %v", err)
			}

			if !reflect.DeepEqual(output, tc.expected) {
				t.Errorf("Process() output is incorrect.\nExpected: %v (type %T)\nGot:      %v (type %T)", tc.expected, tc.expected["id"], output, output["id"])
			}
		})
	}
}
