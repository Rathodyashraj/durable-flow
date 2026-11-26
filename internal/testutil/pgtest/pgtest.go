// Package pgtest gives each test its own empty PostgreSQL database.
//
// One server is shared per test binary:
//  1. DF_TEST_DB_URL, if set (e.g. the Compose Postgres from `make up`), or
//  2. a postgres:17 container started once via Testcontainers (reaped by
//     Ryuk when the test process exits).
//
// Each call to DSN/Pool creates a fresh database on that server and drops it
// when the test ends, so tests can run in parallel without sharing state.
//
// If Docker is unreachable the test is skipped, unless DF_REQUIRE_DOCKER is
// set (CI sets it), in which case it fails.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	tcpg "github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Image is the Postgres version every test runs against.
const Image = "postgres:17"

var (
	serverOnce sync.Once
	serverDSN  string
	serverErr  error
)

func server(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping Postgres test in -short mode")
	}
	if url := os.Getenv("DF_TEST_DB_URL"); url != "" {
		return url
	}
	if os.Getenv("DF_REQUIRE_DOCKER") == "" {
		testcontainers.SkipIfProviderIsNotHealthy(t)
	}
	serverOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		ctr, err := tcpg.Run(ctx, Image,
			tcpg.WithDatabase("postgres"),
			tcpg.WithUsername("df"),
			tcpg.WithPassword("df"),
			tcpg.BasicWaitStrategies(),
		)
		if err != nil {
			serverErr = fmt.Errorf("start postgres container: %w", err)
			return
		}
		serverDSN, serverErr = ctr.ConnectionString(ctx, "sslmode=disable")
	})
	if serverErr != nil {
		t.Fatal(serverErr)
	}
	return serverDSN
}

// DSN creates a fresh, empty database for this test and returns its URL.
func DSN(t *testing.T) string {
	t.Helper()
	base := server(t)

	var b [6]byte
	_, _ = rand.Read(b[:])
	name := "t_" + hex.EncodeToString(b[:])

	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to test server: %v", err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), base)
		if err != nil {
			return
		}
		defer func() { _ = c.Close(context.Background()) }()
		_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})

	u, err := url.Parse(base)
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}
	u.Path = "/" + name
	return u.String()
}

// Pool returns a pgx pool to a fresh database, closed when the test ends.
func Pool(t *testing.T, maxConns int32) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(DSN(t))
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}
