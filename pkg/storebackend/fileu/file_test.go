package fileu

import (
	"context"
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func newObject(value string) runtime.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Test", "value": value,
	}}
}

func value(obj runtime.Unstructured) string {
	v, _, _ := unstructured.NestedString(obj.UnstructuredContent(), "value")
	return v
}

func TestStore(t *testing.T) {
	ctx := t.Context()
	store := newStore(t)
	list := func() map[storebackend.Key]string {
		got := map[storebackend.Key]string{}
		require.NoError(t, store.List(ctx, func(_ context.Context, key storebackend.Key, obj runtime.Unstructured) {
			got[key] = value(obj)
		}))
		return got
	}
	namespaced, cluster := storetest.Key("ns", "a.b-c"), storetest.Key("", "a.b-c")

	_, err := store.Get(ctx, namespaced)
	require.True(t, storebackend.IsNotFound(err), "got %v", err)

	require.NoError(t, store.Create(ctx, namespaced, newObject("1")))
	require.NoError(t, store.Create(ctx, cluster, newObject("2")))
	err = store.Create(ctx, namespaced, newObject("3"))
	require.True(t, storebackend.IsExist(err), "got %v", err)
	require.Equal(t, map[storebackend.Key]string{namespaced: "1", cluster: "2"}, list())

	require.NoError(t, store.Update(ctx, cluster, newObject("4")))
	require.NoError(t, store.UpdateWithKeyFn(ctx, namespaced, func(_ context.Context, obj runtime.Unstructured) runtime.Unstructured {
		return newObject(value(obj) + "-updated")
	}))
	require.Equal(t, map[storebackend.Key]string{namespaced: "1-updated", cluster: "4"}, list())

	require.NoError(t, store.UpdateWithFn(ctx, func(_ context.Context, _ storebackend.Key, obj runtime.Unstructured) runtime.Unstructured {
		return newObject(value(obj) + "!")
	}))
	require.Equal(t, map[storebackend.Key]string{namespaced: "1-updated!", cluster: "4!"}, list())

	require.NoError(t, store.Delete(ctx, namespaced))
	require.NoError(t, store.Delete(ctx, namespaced))
	assert.Equal(t, map[storebackend.Key]string{cluster: "4!"}, list())
}

func TestUpdateWithKeyFnMissing(t *testing.T) {
	store := newStore(t)
	err := store.UpdateWithKeyFn(t.Context(), storetest.Key("ns", "missing"), func(_ context.Context, obj runtime.Unstructured) runtime.Unstructured {
		t.Error("updateFunc must not be called")
		return obj
	})
	require.True(t, storebackend.IsNotFound(err), "got %v", err)
}

func newStore(t *testing.T) storebackend.UnstructuredStorer {
	return newStoreFor(t, t.TempDir(), "widgets")
}

func newStoreFor(t *testing.T, prefix, resource string) storebackend.UnstructuredStorer {
	t.Helper()
	store, err := NewStore(&storebackend.Config{
		Prefix:        prefix,
		GroupResource: schema.GroupResource{Group: "example.com", Resource: resource},
	})
	require.NoError(t, err)
	return store
}

func TestResourcesShareDirectory(t *testing.T) {
	ctx, prefix := t.Context(), t.TempDir()
	key := storetest.Key("ns", "a")
	widgets, widgetSets := newStoreFor(t, prefix, "widgets"), newStoreFor(t, prefix, "widgetsets")
	require.NoError(t, widgets.Create(ctx, key, newObject("widget")))
	require.NoError(t, widgetSets.Create(ctx, key, newObject("widgetset")))

	var got []string
	require.NoError(t, widgets.List(ctx, func(_ context.Context, _ storebackend.Key, obj runtime.Unstructured) {
		got = append(got, value(obj))
	}))
	assert.Equal(t, []string{"widget"}, got)
}
