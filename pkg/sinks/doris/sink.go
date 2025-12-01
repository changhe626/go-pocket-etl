package doris

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/example-user/go-pocket-etl/pkg/core"
	"github.com/example-user/go-pocket-etl/pkg/factory"
)

// init 实现了组件的自注册。
func init() {
	factory.RegisterSink("doris", NewSink)
}

// Sink 实现了 core.Sink 接口，用于将数据批量写入到 Doris 数据库。
type Sink struct {
	client        *http.Client      // HTTP 客户端
	url           string            // Doris Stream Load URL
	user          string            // 用户名
	password      string            // 密码
	columnMapping map[string]string // 列映射关系 (Record 中的键 -> 数据库中的列名)
}

// NewSink 是 doris.Sink 的构造函数，由工厂调用。
func NewSink() core.Sink {
	return &Sink{
		client: &http.Client{
			// doris默认超时时间为 600 秒
			Timeout: 600 * time.Second,
		},
	}
}

// Open 负责解析配置并初始化 Doris Stream Load 设置。
//
// YAML 配置示例:
//
//	sink:
//	  type: doris
//	  params:
//	    host: "http://fe_host:8030/api/db_name/table_name/_stream_load"
//	    user: "admin"
//	    password: "password"
//	    database: "example_db"
//	    table: "users"
//	    column_mapping:
//	      "id": "user_id"
//	      "email": "user_email"
//	      "status": "account_status"
func (s *Sink) Open(config map[string]interface{}) error {
	// 'host' 是必需配置。
	host, ok := config["host"].(string)
	if !ok || host == "" {
		return fmt.Errorf("doris sink: config is missing or has invalid 'host'")
	}
	// 若不以 http:// 开头，则添加 http:// 前缀
	if !strings.HasPrefix(host, "http://") {
		host = "http://" + host
	}
	// 'user' 是必需配置。
	user, ok := config["user"].(string)
	if !ok || user == "" {
		return fmt.Errorf("doris sink: config is missing or has invalid 'user'")
	}
	s.user = user

	// 'password' 是必需配置。
	password, ok := config["password"].(string)
	if !ok {
		return fmt.Errorf("doris sink: config is missing or has invalid 'password'")
	}
	s.password = password

	// 'database' 是必需配置。
	dbName, ok := config["database"].(string)
	if !ok || dbName == "" {
		return fmt.Errorf("doris sink: config is missing or has invalid 'database'")
	}

	// 'table' 是必需配置。
	table, ok := config["table"].(string)
	if !ok || table == "" {
		return fmt.Errorf("doris sink: config is missing or has invalid 'table'")
	}

	// 'port' 是必需配置。
	port, ok := config["port"].(string)
	if !ok || port == "" {
		return fmt.Errorf("doris sink: config is missing or has invalid 'table'")
	}

	s.url = fmt.Sprintf("%s:%s/api/%s/%s/_stream_load", host, port, dbName, table)

	// 'column_mapping' 是必需配置。
	mappingVal, ok := config["column_mapping"]
	if !ok {
		return fmt.Errorf("doris sink: config is missing required key 'column_mapping'")
	}

	// YAML 解析器会将 map 解析为 map[interface{}]interface{}，这里需要进行类型转换。
	mapping, ok := mappingVal.(map[interface{}]interface{})
	if !ok {
		return fmt.Errorf("doris sink: 'column_mapping' is not a valid map, actual type: %T", mappingVal)
	}

	if len(mapping) == 0 {
		return fmt.Errorf("doris sink: 'column_mapping' cannot be empty")
	}

	s.columnMapping = make(map[string]string)
	for k, v := range mapping {
		kStr, okK := k.(string)
		vStr, okV := v.(string)
		if !okK || !okV {
			return fmt.Errorf("doris sink: 'column_mapping' keys and values must all be strings")
		}
		s.columnMapping[kStr] = vStr
	}

	return nil
}

type StreamLoadResponse struct {
	TxnId                  int64  `json:"TxnId"`                  // 导入的事务 ID，用户可不感知
	Label                  string `json:"Label"`                  // 导入 Label，由用户指定或系统自动生成
	Status                 string `json:"Status"`                 // 导入状态："Success"表示成功，"Publish Timeout"表示延迟可见，"Label Already Exists"表示Label重复，"Fail"表示失败
	ExistingJobStatus      string `json:"ExistingJobStatus"`      // 已存在的 Label 对应的导入作业状态："RUNNING"表示执行中，"FINISHED"表示成功
	Message                string `json:"Message"`                // 错误信息提示
	NumberTotalRows        int64  `json:"NumberTotalRows"`        // 导入总处理的行数
	NumberLoadedRows       int64  `json:"NumberLoadedRows"`       // 成功导入的行数
	NumberFilteredRows     int64  `json:"NumberFilteredRows"`     // 数据质量不合格的行数
	NumberUnselectedRows   int64  `json:"NumberUnselectedRows"`   // 被 where 条件过滤的行数
	LoadBytes              int64  `json:"LoadBytes"`              // 导入的字节数
	LoadTimeMs             int64  `json:"LoadTimeMs"`             // 导入完成时间(毫秒)
	BeginTxnTimeMs         int64  `json:"BeginTxnTimeMs"`         // 开始事务耗时(毫秒)
	StreamLoadPutTimeMs    int64  `json:"StreamLoadPutTimeMs"`    // 获取执行计划耗时(毫秒)
	ReadDataTimeMs         int64  `json:"ReadDataTimeMs"`         // 读取数据耗时(毫秒)
	WriteDataTimeMs        int64  `json:"WriteDataTimeMs"`        // 写入数据耗时(毫秒)
	CommitAndPublishTimeMs int64  `json:"CommitAndPublishTimeMs"` // 提交并发布事务耗时(毫秒)
	ErrorURL               string `json:"ErrorURL"`               // 数据质量问题详情URL
}

// Write 将一批记录通过 Doris Stream Load 方式导入。
func (s *Sink) Write(records []core.Record) error {
	if len(records) == 0 {
		return nil
	}

	// 准备 JSON 数据
	var jsonData []byte
	var err error

	// 构造要发送的记录数组
	data := make([]map[string]interface{}, 0, len(records))

	for _, record := range records {
		row := make(map[string]interface{})
		for recordKey, dbCol := range s.columnMapping {
			val, exists := record[recordKey]
			if !exists || val == nil {
				row[dbCol] = nil
			} else {
				row[dbCol] = val
			}
		}
		data = append(data, row)
	}

	jsonData, err = json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal data to JSON: %w", err)
	}

	// 创建 HTTP 请求
	req, err := http.NewRequest("PUT", s.url, bytes.NewReader(jsonData))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	// 添加认证信息和请求头
	req.SetBasicAuth(s.user, s.password)
	req.Header.Set("format", "JSON")
	req.Header.Set("Expect", "100-continue")
	req.Header.Set("strip_outer_array", "TRUE")
	req.Header.Set("label", "label_"+strconv.FormatInt(time.Now().UnixMicro(), 10)) // 唯一标识本次导入任务

	// 发送请求
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to send stream load request: %w", err)
	}

	// 检查响应状态
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("stream load failed with status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("failed to read stream load response body: %w", err)
	}
	defer resp.Body.Close()

	// 解析响应
	var streamLoadResponse StreamLoadResponse
	err = json.Unmarshal(body, &streamLoadResponse)
	if err != nil {
		return fmt.Errorf("failed to unmarshal stream load response: %w", err)
	}
	if streamLoadResponse.Status != "Success" {
		return fmt.Errorf("stream load failed: %s, errUrl: %s", streamLoadResponse.Message, streamLoadResponse.ErrorURL)
	}
	return nil
}

// Close 在此实现中不执行任何操作，因为没有持久连接需要关闭。
func (s *Sink) Close() error {
	return nil
}
