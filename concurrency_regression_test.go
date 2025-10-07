package turso_go_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "github.com/tursodatabase/turso-go"
)

func TestConcurrentWorkloadRespectsContextDeadline(t *testing.T) {
	tempDir := t.TempDir()
	dsn := filepath.Join(tempDir, "hang.db")

	db, err := sql.Open("turso", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	db.SetMaxOpenConns(25)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(1 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := prepareSchema(ctx, db); err != nil {
		t.Fatalf("prepare schema: %v", err)
	}

	workErr := make(chan error, 1)
	go func() {
		workErr <- runConcurrentWorkload(ctx, db)
	}()

	select {
	case err := <-workErr:
		if err != nil {
			t.Fatalf("workload error: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("workload failed to finish within expected deadline (context=%v)", ctx.Err())
	}
}

func prepareSchema(ctx context.Context, db *sql.DB) error {
	const schema = `
CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);
CREATE INDEX IF NOT EXISTS idx_users_created_at ON users(created_at);
`
	if _, err := db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("exec schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, "DELETE FROM users"); err != nil {
		return fmt.Errorf("truncate users: %w", err)
	}
	return nil
}

func runConcurrentWorkload(ctx context.Context, db *sql.DB) error {
	const (
		workers      = 10
		opsPerWorker = 500
	)

	rand.Seed(1)

	var wg sync.WaitGroup
	errs := make(chan error, workers)

	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func(worker int) {
			defer wg.Done()
			errs <- executeWorker(ctx, db, worker, opsPerWorker)
		}(w)
	}

	go func() {
		wg.Wait()
		close(errs)
	}()

	for err := range errs {
		if err != nil {
			return err
		}
	}

	if err := ctx.Err(); err != nil {
		return fmt.Errorf("context ended before workload finished: %w", err)
	}
	return nil
}

func executeWorker(ctx context.Context, db *sql.DB, workerID, ops int) error {
	for i := 0; i < ops; i++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if rand.Intn(100) < 30 {
			if err := execInsert(ctx, db, workerID, i); err != nil {
				return err
			}
		} else {
			if err := execSelect(ctx, db); err != nil {
				return err
			}
		}
	}
	return nil
}

func execInsert(ctx context.Context, db *sql.DB, workerID, iter int) error {
	_, err := db.ExecContext(ctx,
		"INSERT INTO users (name, email, created_at) VALUES (?, ?, ?)",
		fmt.Sprintf("worker_%d", workerID),
		fmt.Sprintf("worker_%d_%d@example.com", workerID, iter),
		time.Now(),
	)
	return sanitizeErr(err)
}

func execSelect(ctx context.Context, db *sql.DB) error {
	row := db.QueryRowContext(ctx, "SELECT id FROM users WHERE id = ?", rand.Intn(5000))
	var dest int
	if err := row.Scan(&dest); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return sanitizeErr(err)
	}
	return nil
}

func sanitizeErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return err
	}
	return fmt.Errorf("database error: %w", err)
}
