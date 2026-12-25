package file

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/apis/example"
)

func newStore(t *testing.T, prefix string) storebackend.Storer[runtime.Object] {
	t.Helper()
	store, err := NewStore[runtime.Object](storetest.Config(prefix))
	require.NoError(t, err)
	return store
}

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storebackend.Storer[runtime.Object] {
		return newStore(t, t.TempDir())
	})
}

func TestObjectsSurviveRestart(t *testing.T) {
	prefix, key := t.TempDir(), storetest.Key("ns", "a")
	require.NoError(t, newStore(t, prefix).Create(t.Context(), key, &example.Pod{}))

	_, err := newStore(t, prefix).Get(t.Context(), key)
	require.NoError(t, err)
}

func TestCorruptedFile(t *testing.T) {
	ctx, prefix, key := t.Context(), t.TempDir(), storetest.Key("ns", "a")
	store := newStore(t, prefix)
	require.NoError(t, store.Create(ctx, key, &example.Pod{}))
	filename := filepath.Join(prefix, example.GroupName, "pods", "ns", "a.json")
	require.NoError(t, os.WriteFile(filename, []byte("{"), 0o644))

	_, err := store.Get(ctx, key)
	require.Error(t, err)
	assert.False(t, storebackend.IsNotFound(err), "a corrupted object is not a missing object")

	err = store.Create(ctx, key, &example.Pod{})
	assert.True(t, storebackend.IsExist(err), "create must not overwrite it, got %v", err)

	require.NoError(t, store.Delete(ctx, key))
	assert.NoFileExists(t, filename, "it must be possible to delete it")
}

func TestLeavesNoTemporaryFiles(t *testing.T) {
	prefix, key := t.TempDir(), storetest.Key("ns", "a")
	store := newStore(t, prefix)
	for range 3 {
		require.NoError(t, store.Update(t.Context(), key, &example.Pod{}))
	}
	entries, err := os.ReadDir(filepath.Join(prefix, example.GroupName, "pods", "ns"))
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, "a.json", entries[0].Name())
}
