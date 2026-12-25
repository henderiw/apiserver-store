package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/internal/storetest"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
)

// dsnEnv holds the connection string of a scratch database, for example
// "host=localhost user=postgres password=postgres dbname=postgres sslmode=disable".
// The tests are skipped without it.
const dsnEnv = "TEST_POSTGRES_DSN"

var storeCount atomic.Int32

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		t.Skipf("%s is not set", dsnEnv)
	}
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	return db
}

// newStore returns a store with its own schema, which is dropped after the test. The
// dash in the group must be quoted in SQL.
func newStore(t *testing.T, db *sql.DB) storebackend.Storer[runtime.Object] {
	t.Helper()
	cfg := storetest.Config("")
	cfg.GroupResource.Group = fmt.Sprintf("store-test%d-%d.example.com", storeCount.Add(1), time.Now().UnixNano())
	store, err := NewStore[runtime.Object](db, cfg)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec("DROP SCHEMA " + pq.QuoteIdentifier(convert_to_schema(cfg.GroupResource.Group)) + " CASCADE")
		assert.NoError(t, err)
	})
	return store
}

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storebackend.Storer[runtime.Object] {
		return newStore(t, openDB(t))
	})
}

// A transaction must not need a second connection, otherwise it blocks forever when the
// connection pool is exhausted.
func TestSingleConnection(t *testing.T) {
	db := openDB(t)
	db.SetMaxOpenConns(1)
	store := newStore(t, db)
	key := storetest.Key("ns", "a")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	require.NoError(t, store.Create(ctx, key, &example.Pod{}))
	require.NoError(t, store.UpdateWithKeyFn(ctx, key, func(_ context.Context, obj runtime.Object) runtime.Object { return obj }))
	require.NoError(t, store.UpdateWithFn(ctx, func(_ context.Context, _ storebackend.Key, obj runtime.Object) runtime.Object { return obj }))

	// a failed transaction must give its connection back
	require.Error(t, store.UpdateWithKeyFn(ctx, storetest.Key("ns", "missing"), nil))
	_, err := store.Get(ctx, key)
	require.NoError(t, err)
}

func TestWriteErrorsAreReported(t *testing.T) {
	db := openDB(t)
	store := newStore(t, db)
	table := store.(*PostgresDB[runtime.Object]).pgdb.tableName()
	_, err := db.Exec("DROP TABLE " + table)
	require.NoError(t, err)

	require.Error(t, store.Create(t.Context(), storetest.Key("ns", "a"), &example.Pod{}))
	require.Error(t, store.Apply(t.Context(), storetest.Key("ns", "a"), &example.Pod{}))
}
