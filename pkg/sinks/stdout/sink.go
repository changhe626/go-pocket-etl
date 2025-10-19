package stdout

import (
	"encoding/json"
	"fmt"

	"github.com/example-user/go-pocket-etl/pkg/core"
	"github.com/example-user/go-pocket-etl/pkg/factory"
	"github.com/sirupsen/logrus"
)

// init 实现了组件的自注册。
func init() {
	factory.RegisterSink("stdout", NewSink)
}

// Sink 实现了 core.Sink 接口，用于将数据记录打印到标准输出（控制台）。
// 它是开发和调试 ETL 流程的理想工具，可以让你即时看到数据经过所有转换后的最终形态。
type Sink struct {
	format string // 输出格式。
}

// NewSink 是 stdout.Sink 的构造函数，由工厂调用。
func NewSink() core.Sink {
	return &Sink{
		format: "json", // 默认为 json 格式，因为它具有良好的可读性和结构。
	}
}

// Open 从配置中解析格式化选项。
//
// YAML 配置示例:
//
//	sink:
//	  type: stdout
//	  params:
//	    format: "json" # 可选，目前是唯一支持的格式
func (s *Sink) Open(config map[string]interface{}) error {
	// 'format' 是可选配置，默认为 "json"。
	if format, ok := config["format"].(string); ok {
		// 当前只支持 "json" 格式。
		if format != "json" {
			return fmt.Errorf("stdout sink: unsupported format '%s'. Only 'json' is currently supported", format)
		}
		s.format = format
	}
	logrus.Info("Stdout sink initialized.")
	return nil
}

// Write 将一批记录根据指定的格式打印到标准输出。
// 它会逐条处理记录，即使某条记录序列化失败，也不会中断整个批次。
func (s *Sink) Write(records []core.Record) error {
	if len(records) == 0 {
		return nil
	}

	for _, record := range records {
		switch s.format {
		case "json":
			// 使用 MarshalIndent 来获得带缩进、格式优美的JSON输出，便于人工阅读。
			recordBytes, err := json.MarshalIndent(record, "", "  ")
			if err != nil {
				// 如果单条记录序列化失败，记录错误并继续处理下一条，以保证管道的健壮性。
				logrus.Errorf("Failed to marshal record to JSON for stdout: %v", err)
				continue
			}
			fmt.Println(string(recordBytes))
		default:
			// 理论上不会执行到这里，因为 Open 方法已经做了检查。
			return fmt.Errorf("internal error: unsupported format '%s'", s.format)
		}
	}

	return nil
}

// Close 是一个无操作（no-op）方法，因为应用程序通常不需要（也不能）关闭标准输出流。
func (s *Sink) Close() error {
	return nil
}
