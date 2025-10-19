package mask_data

import (
	"crypto/md5"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func TestMaskDataProcessor(t *testing.T) {
	originalEmail := "sensitive.email@example.com"

	// Pre-calculate expected hash values
	md5Hasher := md5.New()
	md5Hasher.Write([]byte(originalEmail))
	expectedMd5 := hex.EncodeToString(md5Hasher.Sum(nil))

	sha256Hasher := sha256.New()
	sha256Hasher.Write([]byte(originalEmail))
	expectedSha256 := hex.EncodeToString(sha256Hasher.Sum(nil))

	testCases := []struct {
		name         string
		config       map[string]interface{}
		input        core.Record
		expectedValue string
	}{
		{
			name:   "MD5 Masking",
			config: map[string]interface{}{"column": "email", "method": "md5"},
			input:  core.Record{"id": 1, "email": originalEmail},
			expectedValue: expectedMd5,
		},
		{
			name:   "SHA256 Masking",
			config: map[string]interface{}{"column": "email", "method": "sha256"},
			input:  core.Record{"id": 1, "email": originalEmail},
			expectedValue: expectedSha256,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProcessor()
			if err := p.Open(tc.config); err != nil {
				t.Fatalf("Failed to open processor: %v", err)
			}

			output, err := p.Process(tc.input)
			if err != nil {
				t.Fatalf("Process() returned an unexpected error: %v", err)
			}

			maskedValue, ok := output["email"].(string)
			if !ok {
				t.Fatalf("Masked value is not a string")
			}

			if maskedValue != tc.expectedValue {
				t.Errorf("Masked value is incorrect.\nExpected: %s\nGot:      %s", tc.expectedValue, maskedValue)
			}

			// Check that other columns are untouched
			if output["id"] != tc.input["id"] {
				t.Errorf("Processor incorrectly modified a column that should not have been touched.")
			}
		})
	}
}
