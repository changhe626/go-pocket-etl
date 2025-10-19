package rename_column

import (
	"reflect"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func TestRenameColumnProcessor(t *testing.T) {
	// 1. 创建并配置处理器
	p := NewProcessor()
	config := map[string]interface{}{
		"mapping": map[interface{}]interface{}{
			"user_id":   "id",
			"user_name": "name",
		},
	}

	if err := p.Open(config); err != nil {
		t.Fatalf("Failed to open processor: %v", err)
	}

	// 2. 创建输入数据
	inputRecord := core.Record{
		"user_id":   123,
		"user_name": "Alice",
		"status":    "active", // This column should be untouched
	}

	// 3. 执行处理
	outputRecord, err := p.Process(inputRecord)
	if err != nil {
		t.Fatalf("Process() returned an unexpected error: %v", err)
	}

	// 4. 定义期望的输出
	expectedRecord := core.Record{
		"id":     123,
		"name":   "Alice",
		"status": "active",
	}

	// 5. 断言结果是否符合预期
	if !reflect.DeepEqual(outputRecord, expectedRecord) {
		t.Errorf("Process() output is incorrect.\nExpected: %v\nGot:      %v", expectedRecord, outputRecord)
	}

	// 6. 额外检查，确保旧的列名已不存在
	if _, exists := outputRecord["user_id"]; exists {
		t.Errorf("Old column 'user_id' should not exist in the output record")
	}
	if _, exists := outputRecord["user_name"]; exists {
		t.Errorf("Old column 'user_name' should not exist in the output record")
	}
}
