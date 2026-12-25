package badgerdb

import (
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

func newStore(t *testing.T) storebackend.Storer[runtime.Object] {
	t.Helper()
	db, err := badger.Open(badger.DefaultOptions("").WithInMemory(true).WithLoggingLevel(badger.ERROR))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })
	store, err := NewStore[runtime.Object](db, storetest.Config(""))
	require.NoError(t, err)
	return store
}

func TestStore(t *testing.T) {
	storetest.Run(t, newStore)
}

func TestNotFoundKeepsBadgerError(t *testing.T) {
	_, err := newStore(t).Get(t.Context(), storetest.Key("ns", "missing"))
	require.ErrorIs(t, err, badger.ErrKeyNotFound)
}
