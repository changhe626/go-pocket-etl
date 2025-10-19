package pgsql

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/example-user/go-pocket-etl/pkg/core"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// setupPostgresContainer 启动一个临时的 PostgreSQL Docker 容器用于测试。
func setupPostgresContainer(t *testing.T) (string, func()) {
	t.Helper()
	ctx := context.Background()

	dbName := "testdb"
	dbUser := "testuser"
	dbPassword := "testpass"

	pgContainer, err := postgres.RunContainer(ctx,
		testcontainers.WithImage("postgres:15-alpine"),
		postgres.WithDatabase(dbName),
		postgres.WithUsername(dbUser),
		postgres.WithPassword(dbPassword),
		// 使用 WithWaitStrategy 包装等待策略
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithStartupTimeout(120*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("Failed to start postgres container: %s", err)
	}

	cleanup := func() {
		if err := pgContainer.Terminate(ctx); err != nil {
			t.Fatalf("Failed to terminate postgres container: %s", err)
		}
	}

	// 获取容器的动态 DSN
	host, err := pgContainer.Host(ctx)
	if err != nil {
		t.Fatalf("Failed to get container host: %v", err)
	}
	port, err := pgContainer.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatalf("Failed to get container port: %v", err)
	}
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable", dbUser, dbPassword, host, port.Port(), dbName)

	return dsn, cleanup
}

func TestPgSQLSink_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode.")
	}

	// 1. 启动 PostgreSQL 容器
	dsn, cleanup := setupPostgresContainer(t)
	t.Cleanup(cleanup)

	// 2. 在临时数据库中创建测试表
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatalf("Failed to connect to test postgres: %v", err)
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
