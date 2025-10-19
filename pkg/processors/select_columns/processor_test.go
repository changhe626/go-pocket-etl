package select_columns

import (
	"reflect"
	"testing"

	"github.com/example-user/go-pocket-etl/pkg/core"
)

func TestSelectColumnsProcessor(t *testing.T) {
	// 1. 创建并配置处理器
	p := NewProcessor()
	config := map[string]interface{}{
		"columns": []interface{}{"id", "email"},
	}

	if err := p.Open(config); err != nil {
		t.Fatalf("Failed to open processor: %v", err)
	}

	// 2. 创建输入数据
	inputRecord := core.Record{
		"id":     1,
		"name":   "test_user",
		"email":  "test@example.com",
		"status": "active",
	}

	// 3. 执行处理
	outputRecord, err := p.Process(inputRecord)
	if err != nil {
		t.Fatalf("Process() returned an unexpected error: %v", err)
	}

	// 4. 定义期望的输出
	expectedRecord := core.Record{
		"id":    1,
		"email": "test@example.com",
	}

	// 5. 断言结果是否符合预期
	if !reflect.DeepEqual(outputRecord, expectedRecord) {
		t.Errorf("Process() output is incorrect.\nExpected: %v\nGot:      %v", expectedRecord, outputRecord)
	}

	// 6. 额外检查，确保不包含多余的列
	if len(outputRecord) != len(expectedRecord) {
		t.Errorf("Process() output has incorrect number of columns. Expected %d, got %d", len(expectedRecord), len(outputRecord))
	}
}

func TestSelectColumnsProcessor_ColumnNotExists(t *testing.T) {
	// 测试当要选择的列在原始记录中不存在时，处理器是否能正常工作
	p := NewProcessor()
	config := map[string]interface{}{
		"columns": []interface{}{"id", "non_existent_column"},
	}

	if err := p.Open(config); err != nil {
		t.Fatalf("Failed to open processor: %v", err)
	}

	inputRecord := core.Record{
		"id":   1,
		"name": "test_user",
	}

	outputRecord, err := p.Process(inputRecord)
	if err != nil {
		t.Fatalf("Process() returned an unexpected error: %v", err)
	}

	expectedRecord := core.Record{
		"id": 1,
	}

	if !reflect.DeepEqual(outputRecord, expectedRecord) {
		t.Errorf("Process() output is incorrect when a column is missing.\nExpected: %v\nGot:      %v", expectedRecord, outputRecord)
	}
}
