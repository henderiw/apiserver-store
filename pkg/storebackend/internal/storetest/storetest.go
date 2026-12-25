// Package storetest holds the contract that every storebackend.Storer has to fulfil.
package storetest

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/apis/example/install"
	examplev1 "k8s.io/apiserver/pkg/apis/example/v1"
)

const (
	counterLabel = "counter"
	concurrency  = 10
)

// Config returns a storage config for the example Pod.
func Config(prefix string) *storebackend.Config {
	scheme := runtime.NewScheme()
	install.Install(scheme)
	return &storebackend.Config{
		GroupResource: schema.GroupResource{Group: example.GroupName, Resource: "pods"},
		Prefix:        prefix,
		Codec:         serializer.NewCodecFactory(scheme).LegacyCodec(examplev1.SchemeGroupVersion),
		NewFunc:       func() runtime.Object { return &example.Pod{} },
	}
}

// Key returns the key of an object. The namespace is empty for cluster-scoped objects.
func Key(namespace, name string) storebackend.Key {
	return storebackend.KeyFromNSN(types.NamespacedName{Namespace: namespace, Name: name})
}

func newPod(key storebackend.Key, counter int) runtime.Object {
	return &example.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: key.Namespace,
		Name:      key.Name,
		Labels:    map[string]string{counterLabel: strconv.Itoa(counter)},
	}}
}

func counter(t *testing.T, obj runtime.Object) int {
	t.Helper()
	pod, ok := obj.(*example.Pod)
	require.True(t, ok, "unexpected object %T", obj)
	n, err := strconv.Atoi(pod.Labels[counterLabel])
	require.NoError(t, err)
	return n
}

func increment(obj runtime.Object) runtime.Object {
	pod := obj.(*example.Pod).DeepCopy()
	n, _ := strconv.Atoi(pod.Labels[counterLabel])
	pod.Labels[counterLabel] = strconv.Itoa(n + 1)
	return pod
}

func list(t *testing.T, store storebackend.Storer[runtime.Object]) map[string]int {
	t.Helper()
	got := map[string]int{}
	require.NoError(t, store.List(context.Background(), func(_ context.Context, key storebackend.Key, obj runtime.Object) {
		got[key.Namespace+"/"+key.Name] = counter(t, obj)
	}))
	return got
}

// Run verifies the contract. newStore must return an empty store.
func Run(t *testing.T, newStore func(t *testing.T) storebackend.Storer[runtime.Object]) {
	ctx := context.Background()
	for scope, key := range map[string]storebackend.Key{
		"namespaced": Key("ns", "a.b-c"),
		"cluster":    Key("", "a.b-c"),
	} {
		t.Run("lifecycle/"+scope, func(t *testing.T) {
			store := newStore(t)

			_, err := store.Get(ctx, key)
			require.True(t, storebackend.IsNotFound(err), "get missing: got %v", err)

			require.NoError(t, store.Create(ctx, key, newPod(key, 1)))
			err = store.Create(ctx, key, newPod(key, 2))
			require.True(t, storebackend.IsExist(err), "create existing: got %v", err)

			obj, err := store.Get(ctx, key)
			require.NoError(t, err)
			assert.Equal(t, 1, counter(t, obj), "a failed create must not change the object")
			assert.Equal(t, key.Name, obj.(*example.Pod).Name)
			assert.Equal(t, key.Namespace, obj.(*example.Pod).Namespace)

			require.NoError(t, store.Update(ctx, key, newPod(key, 3)))
			require.NoError(t, store.Apply(ctx, key, newPod(key, 4)), "apply must replace an existing object")
			assert.Equal(t, map[string]int{key.Namespace + "/" + key.Name: 4}, list(t, store))

			require.NoError(t, store.Delete(ctx, key))
			_, err = store.Get(ctx, key)
			require.True(t, storebackend.IsNotFound(err), "get deleted: got %v", err)
			require.NoError(t, store.Delete(ctx, key), "deleting a missing object is not an error")
			assert.Empty(t, list(t, store))
		})
	}

	t.Run("update and apply create missing objects", func(t *testing.T) {
		store := newStore(t)
		require.NoError(t, store.Update(ctx, Key("ns", "updated"), newPod(Key("ns", "updated"), 1)))
		require.NoError(t, store.Apply(ctx, Key("ns", "applied"), newPod(Key("ns", "applied"), 2)))
		assert.Equal(t, map[string]int{"ns/updated": 1, "ns/applied": 2}, list(t, store))
	})

	t.Run("list and UpdateWithFn", func(t *testing.T) {
		store := newStore(t)
		want := map[string]int{}
		for i, key := range []storebackend.Key{Key("ns1", "a"), Key("ns1", "b"), Key("ns2", "a"), Key("", "a")} {
			require.NoError(t, store.Create(ctx, key, newPod(key, i)))
			want[key.Namespace+"/"+key.Name] = i
		}
		require.Equal(t, want, list(t, store))
		require.NoError(t, store.List(ctx, nil))

		require.NoError(t, store.UpdateWithFn(ctx, func(_ context.Context, _ storebackend.Key, obj runtime.Object) runtime.Object {
			return increment(obj)
		}))
		for k := range want {
			want[k]++
		}
		assert.Equal(t, want, list(t, store))
	})

	t.Run("the list visitor can use the store", func(t *testing.T) {
		store := newStore(t)
		for _, name := range []string{"a", "b"} {
			require.NoError(t, store.Create(ctx, Key("ns", name), newPod(Key("ns", name), 1)))
		}
		require.NoError(t, store.List(ctx, func(ctx context.Context, key storebackend.Key, _ runtime.Object) {
			_, err := store.Get(ctx, key)
			assert.NoError(t, err)
			assert.NoError(t, store.Delete(ctx, key))
		}))
		assert.Empty(t, list(t, store))
	})

	t.Run("UpdateWithKeyFn on a missing object", func(t *testing.T) {
		store := newStore(t)
		err := store.UpdateWithKeyFn(ctx, Key("ns", "missing"), func(_ context.Context, obj runtime.Object) runtime.Object {
			t.Error("updateFunc must not be called")
			return obj
		})
		require.True(t, storebackend.IsNotFound(err), "got %v", err)
		assert.Empty(t, list(t, store))
	})

	t.Run("concurrent UpdateWithKeyFn loses no update", func(t *testing.T) {
		store := newStore(t)
		key := Key("ns", "a")
		require.NoError(t, store.Create(ctx, key, newPod(key, 0)))
		parallel(func(int) {
			for range 5 {
				assert.NoError(t, store.UpdateWithKeyFn(ctx, key, func(_ context.Context, obj runtime.Object) runtime.Object {
					return increment(obj)
				}))
			}
		})
		assert.Equal(t, map[string]int{"ns/a": concurrency * 5}, list(t, store))
	})

	t.Run("only one concurrent Create succeeds", func(t *testing.T) {
		store := newStore(t)
		for round := range 20 {
			key := Key("ns", fmt.Sprintf("obj-%d", round))
			var created atomic.Int32
			parallel(func(i int) {
				switch err := store.Create(ctx, key, newPod(key, i)); {
				case err == nil:
					created.Add(1)
				case !storebackend.IsExist(err):
					t.Errorf("unexpected error: %v", err)
				}
			})
			require.Equal(t, int32(1), created.Load())
		}
	})

	t.Run("concurrent readers never see a partial object", func(t *testing.T) {
		store := newStore(t)
		key := Key("ns", "a")
		require.NoError(t, store.Create(ctx, key, newPod(key, 0)))
		parallel(func(i int) {
			for range 20 {
				if i%2 == 0 {
					assert.NoError(t, store.Update(ctx, key, newPod(key, i)))
				} else {
					_, err := store.Get(ctx, key)
					assert.NoError(t, err)
				}
			}
		})
	})
}

// parallel calls fn concurrently and waits until all calls returned.
func parallel(fn func(i int)) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			fn(i)
		}()
	}
	close(start)
	wg.Wait()
}
