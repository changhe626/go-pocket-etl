package mysql

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/example-user/go-pocket-etl/pkg/core"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/mysql"
	"github.com/testcontainers/testcontainers-go/wait"
)

// setupMySQLContainer 启动一个临时的 MySQL Docker 容器用于测试。
// 它返回一个可用于连接该容器的 DSN 和一个用于在测试后清理容器的函数。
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
		// 使用 WithWaitStrategy 包装等待策略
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

	// 获取容器的动态 DSN
	dsn, err := mysqlContainer.ConnectionString(ctx, "multiStatements=true")
	if err != nil {
		t.Fatalf("Failed to get connection string: %s", err)
	}

	return dsn, cleanup
}

func TestMySQLSink_Integration(t *testing.T) {
	// 跳过测试，如果设置了 "-short" 标志，因为这是慢速的集成测试。
	if testing.Short() {
		t.Skip("Skipping integration test in short mode.")
	}

	// 1. 启动 MySQL 容器
	dsn, cleanup := setupMySQLContainer(t)
	t.Cleanup(cleanup)

	// 2. 在临时数据库中创建测试表
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("Failed to connect to test mysql: %v", err)
	}
	defer db.Close()

	createTableSQL := `
    CREATE TABLE test_users (
        user_id INT PRIMARY KEY,
        username VARCHAR(50),
        email VARCHAR(50)
    );`
	_, err = db.Exec(createTableSQL)
	if err != nil {
		t.Fatalf("Failed to create test table: %v", err)
	}

	// 3. 创建并运行 Sink
	sink := NewSink()
	config := map[string]interface{}{
		"dsn":   dsn,
		"table": "test_users",
		"column_mapping": map[string]interface{}{
			"id":    "user_id",
			"name":  "username",
			"email": "email",
		},
	}

	if err := sink.Open(config); err != nil {
		t.Fatalf("Sink.Open() failed: %v", err)
	}
	defer sink.Close()

	// 4. 准备写入数据
	inputRecords := []core.Record{
		{"id": 1, "name": "Alice", "email": "alice@example.com"},
		{"id": 2, "name": "Bob", "email": "bob@example.com"},
	}

	if err := sink.Write(inputRecords); err != nil {
		t.Fatalf("Sink.Write() failed: %v", err)
	}

	// 5. 验证数据是否已正确写入
	var count int
	err = db.QueryRow("SELECT COUNT(*) FROM test_users").Scan(&count)
	if err != nil {
		t.Fatalf("Failed to query count: %v", err)
	}

	if count != 2 {
		t.Errorf("Expected count to be 2, but got %d", count)
	}
}
