package mysql

import (
	"context"
	"database/sql"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/example-user/go-pocket-etl/pkg/core"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mysql"
	"github.com/testcontainers/testcontainers-go/wait"
)

// setupMySQLContainer 辅助函数，与 Sink 测试中使用的相同
func setupMySQLContainer(t *testing.T) (string, func()) {
	t.Helper()
	ctx := context.Background()

	dbName := "testdb"
	dbUser := "testuser"
	dbPassword := "testpass"

	mysqlContainer, err := mysql.RunContainer(ctx,
		testcontainers.WithImage("mysql:8.0"),
		mysql.WithDatabase(dbName),
		mysql.WithUsername(dbUser),
		mysql.WithPassword(dbPassword),
		testcontainers.WithWaitStrategy(
			wait.ForLog("port: 3306  MySQL Community Server - GPL").WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("Failed to start mysql container: %s", err)
	}

	cleanup := func() {
		if err := mysqlContainer.Terminate(ctx); err != nil {
			t.Fatalf("Failed to terminate mysql container: %s", err)
		}
	}

	dsn, err := mysqlContainer.ConnectionString(ctx, "multiStatements=true")
	if err != nil {
		t.Fatalf("Failed to get connection string: %s", err)
	}

	return dsn, cleanup
}

func TestMySQLSource_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode.")
	}

	// 1. 启动 MySQL 容器
	dsn, cleanup := setupMySQLContainer(t)
	t.Cleanup(cleanup)

	// 2. 连接到数据库并创建测试表、插入数据
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("Failed to connect to test mysql: %v", err)
	}
	defer db.Close()

	createTableSQL := `
    CREATE TABLE users (
        id INT PRIMARY KEY,
        name VARCHAR(50),
        email VARCHAR(50)
    );`
	_, err = db.Exec(createTableSQL)
	if err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	insertDataSQL := `
    INSERT INTO users (id, name, email) VALUES
    (1, 'Alice', 'alice@example.com'),
    (2, 'Bob', 'bob@example.com');`
	_, err = db.Exec(insertDataSQL)
	if err != nil {
		t.Fatalf("Failed to insert test data: %v", err)
	}

	// 3. 创建并运行 Source
	source := NewSource()
	config := map[string]interface{}{
		"dsn":   dsn,
		"query": "SELECT id, name, email FROM users ORDER BY id ASC",
	}

	if err := source.Open(config); err != nil {
		t.Fatalf("Source.Open() failed: %v", err)
	}
	defer source.Close()

	// 4. 读取数据并验证
	var records []core.Record
	for {
		record, err := source.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			t.Fatalf("Source.Read() failed: %v", err)
		}
		records = append(records, record)
	}

	// 期望的记录 (注意：数据库读取的 int 类型会是 string，因为我们用 sql.RawBytes 转换的)
	expectedRecords := []core.Record{
		{"id": "1", "name": "Alice", "email": "alice@example.com"},
		{"id": "2", "name": "Bob", "email": "bob@example.com"},
	}

	if len(records) != len(expectedRecords) {
		t.Fatalf("Expected %d records, but got %d", len(expectedRecords), len(records))
	}

	if !reflect.DeepEqual(records, expectedRecords) {
		t.Errorf("Records do not match expected.\nExpected: %v\nGot:      %v", expectedRecords, records)
	}
}
