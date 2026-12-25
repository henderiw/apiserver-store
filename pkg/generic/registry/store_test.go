package registry

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/registry/rest"
)

var (
	errStorage = errors.New("storage failure")
	errDenied  = apierrors.NewForbidden(podResource, "a", errors.New("denied"))
	dryRunAll  = []string{metav1.DryRunAll}
)

func newPod(name string, finalizers ...string) *example.Pod {
	return &example.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Finalizers: finalizers}}
}

func mustCreate(t *testing.T, store *Store, pod *example.Pod) *example.Pod {
	t.Helper()
	obj, err := store.Create(testContext(), pod, nil, &metav1.CreateOptions{})
	require.NoError(t, err)
	return obj.(*example.Pod).DeepCopy()
}

func get(t *testing.T, store *Store, name string) *example.Pod {
	t.Helper()
	obj, err := store.Get(testContext(), name, &metav1.GetOptions{})
	require.NoError(t, err)
	return obj.(*example.Pod)
}

func requireStored(t *testing.T, strategy *testStrategy, name string, want bool) {
	t.Helper()
	_, err := strategy.storage.Get(context.Background(), testKey(name))
	if want {
		require.NoError(t, err)
		return
	}
	require.True(t, storebackend.IsNotFound(err), "object still stored, err: %v", err)
}

func update(store *Store, pod *example.Pod, opts *metav1.UpdateOptions) (runtime.Object, bool, error) {
	return store.Update(testContext(), pod.Name, rest.DefaultUpdatedObjectInfo(pod), nil, nil, false, opts)
}

func TestCreate(t *testing.T) {
	store, strategy := newTestStore(t)
	pod := mustCreate(t, store, newPod("a"))
	assert.Equal(t, testNamespace, pod.Namespace)
	assert.NotEmpty(t, pod.UID)
	assert.False(t, pod.CreationTimestamp.IsZero())
	requireStored(t, strategy, "a", true)

	generated := mustCreate(t, store, &example.Pod{ObjectMeta: metav1.ObjectMeta{GenerateName: "gen-"}})
	assert.Regexp(t, "^gen-.+", generated.Name)
}

func TestCreateExisting(t *testing.T) {
	for name, dryRun := range map[string][]string{"create": nil, "dry run": dryRunAll} {
		t.Run(name, func(t *testing.T) {
			store, strategy := newTestStore(t)
			mustCreate(t, store, newPod("a"))
			strategy.invoked.Store(0)

			_, err := store.Create(testContext(), newPod("a"), nil, &metav1.CreateOptions{DryRun: dryRun})
			require.True(t, apierrors.IsAlreadyExists(err), "got %v", err)
			assert.Zero(t, strategy.invoked.Load(), "nothing may be invoked for a rejected request")
		})
	}
}

func TestConcurrentCreate(t *testing.T) {
	store, strategy := newTestStore(t)
	// another client creates the object right after the store verified that there is none
	strategy.createErr = storebackend.NewAlreadyExistsError("ns.a")
	_, err := store.Create(testContext(), newPod("a"), nil, &metav1.CreateOptions{})
	require.True(t, apierrors.IsAlreadyExists(err), "got %v", err)
}

func TestCreateRejected(t *testing.T) {
	store, strategy := newTestStore(t)
	deny := func(context.Context, runtime.Object) error { return errDenied }
	_, err := store.Create(testContext(), newPod("a"), deny, &metav1.CreateOptions{})
	require.True(t, apierrors.IsForbidden(err), "got %v", err)
	requireStored(t, strategy, "a", false)
}

func TestNilOptions(t *testing.T) {
	store, strategy := newTestStore(t)
	obj, err := store.Create(testContext(), newPod("a"), nil, nil)
	require.NoError(t, err)
	_, _, err = update(store, obj.(*example.Pod).DeepCopy(), nil)
	require.NoError(t, err)
	_, deleted, err := store.Delete(testContext(), "a", nil, nil)
	require.NoError(t, err)
	assert.True(t, deleted)
	requireStored(t, strategy, "a", false)
}

func TestUpdate(t *testing.T) {
	store, _ := newTestStore(t)
	stale := mustCreate(t, store, newPod("a"))

	pod := stale.DeepCopy()
	pod.Labels = map[string]string{"k": "v"}
	obj, created, err := update(store, pod, &metav1.UpdateOptions{})
	require.NoError(t, err)
	assert.False(t, created)
	assert.NotEqual(t, stale.ResourceVersion, obj.(*example.Pod).ResourceVersion)
	assert.Equal(t, "v", get(t, store, "a").Labels["k"])

	_, _, err = update(store, stale, &metav1.UpdateOptions{})
	require.True(t, apierrors.IsConflict(err), "got %v", err)
}

func TestUnconditionalUpdate(t *testing.T) {
	for _, allowed := range []bool{true, false} {
		t.Run(strconv.FormatBool(allowed), func(t *testing.T) {
			store, strategy := newTestStore(t)
			strategy.allowUnconditionalUpdate = allowed
			pod := mustCreate(t, store, newPod("a"))
			pod.ResourceVersion = ""
			_, _, err := update(store, pod, &metav1.UpdateOptions{})
			assert.Equal(t, allowed, err == nil, "got %v", err)
		})
	}
}

func TestUpdateMissing(t *testing.T) {
	t.Run("not allowed", func(t *testing.T) {
		store, _ := newTestStore(t)
		_, _, err := update(store, newPod("a"), &metav1.UpdateOptions{})
		require.True(t, apierrors.IsNotFound(err), "got %v", err)
	})
	t.Run("creates", func(t *testing.T) {
		store, strategy := newTestStore(t)
		strategy.allowCreateOnUpdate = true
		info := rest.DefaultUpdatedObjectInfo(newPod("a"), func(_ context.Context, obj, old runtime.Object) (runtime.Object, error) {
			assert.NotNil(t, old, "transformers such as field management need an object")
			return obj, nil
		})
		_, created, err := store.Update(testContext(), "a", info, nil, nil, false, &metav1.UpdateOptions{})
		require.NoError(t, err)
		assert.True(t, created)
		requireStored(t, strategy, "a", true)
	})
	t.Run("subresource", func(t *testing.T) {
		store, _ := newTestStore(t)
		status := *store
		status.CreateStrategy = nil
		_, _, err := status.Update(testContext(), "a", rest.DefaultUpdatedObjectInfo(newPod("a")), nil, nil, true, &metav1.UpdateOptions{})
		require.True(t, apierrors.IsNotFound(err), "got %v", err)
	})
}

// A storage failure must not be mistaken for a missing object, because that would
// overwrite the existing one.
func TestGetFailure(t *testing.T) {
	store, strategy := newTestStore(t)
	strategy.allowCreateOnUpdate = true
	pod := mustCreate(t, store, newPod("a"))
	strategy.getErr = errStorage
	strategy.invoked.Store(0)

	_, _, err := update(store, pod, &metav1.UpdateOptions{})
	require.True(t, apierrors.IsInternalError(err), "update: got %v", err)
	_, _, err = store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
	require.True(t, apierrors.IsInternalError(err), "delete: got %v", err)
	assert.Zero(t, strategy.invoked.Load())
}

func TestStrategyErrorsKeepTheirStatus(t *testing.T) {
	tests := map[string]struct {
		err  error
		want func(error) bool
	}{
		"api error":         {errDenied, apierrors.IsForbidden},
		"wrapped api error": {fmt.Errorf("wrapped: %w", errDenied), apierrors.IsForbidden},
		"storage not found": {storebackend.NewNotFoundError("ns.a"), apierrors.IsNotFound},
		"other":             {errStorage, apierrors.IsInternalError},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			store, strategy := newTestStore(t)
			pod := mustCreate(t, store, newPod("a"))
			strategy.createErr, strategy.updateErr, strategy.deleteErr = tc.err, tc.err, tc.err

			_, err := store.Create(testContext(), newPod("b"), nil, &metav1.CreateOptions{})
			assert.True(t, tc.want(err), "create: got %v", err)
			_, _, err = update(store, pod, &metav1.UpdateOptions{})
			assert.True(t, tc.want(err), "update: got %v", err)
			_, _, err = store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
			assert.True(t, tc.want(err), "delete: got %v", err)
		})
	}
}

func TestDelete(t *testing.T) {
	store, strategy := newTestStore(t)
	mustCreate(t, store, newPod("a"))

	_, deleted, err := store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{DryRun: dryRunAll})
	require.NoError(t, err)
	assert.True(t, deleted)
	requireStored(t, strategy, "a", true)

	_, deleted, err = store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
	require.NoError(t, err)
	assert.True(t, deleted)
	requireStored(t, strategy, "a", false)

	_, _, err = store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
	require.True(t, apierrors.IsNotFound(err), "got %v", err)
}

func TestDeleteRejected(t *testing.T) {
	otherUID, otherRV := types.UID("other"), "999"
	tests := map[string]struct {
		preconditions *metav1.Preconditions
		validation    rest.ValidateObjectFunc
		want          func(error) bool
	}{
		"admission": {
			validation: func(context.Context, runtime.Object) error { return errDenied },
			want:       apierrors.IsForbidden,
		},
		"uid precondition":             {preconditions: &metav1.Preconditions{UID: &otherUID}, want: apierrors.IsConflict},
		"resourceVersion precondition": {preconditions: &metav1.Preconditions{ResourceVersion: &otherRV}, want: apierrors.IsConflict},
	}
	for name, tc := range tests {
		for _, finalizers := range [][]string{nil, {"example.com/f"}} {
			t.Run(fmt.Sprintf("%s/finalizers=%d", name, len(finalizers)), func(t *testing.T) {
				store, strategy := newTestStore(t)
				mustCreate(t, store, newPod("a", finalizers...))
				strategy.invoked.Store(0)

				_, _, err := store.Delete(testContext(), "a", tc.validation, &metav1.DeleteOptions{Preconditions: tc.preconditions})
				require.True(t, tc.want(err), "got %v", err)
				requireStored(t, strategy, "a", true)
				assert.Nil(t, get(t, store, "a").DeletionTimestamp)
				assert.Zero(t, strategy.invoked.Load(), "nothing may be invoked for a rejected request")
			})
		}
	}
}

func TestDeleteWithFinalizers(t *testing.T) {
	store, strategy := newTestStore(t)
	mustCreate(t, store, newPod("a", "example.com/f"))

	_, _, err := store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{DryRun: dryRunAll})
	require.NoError(t, err)
	assert.Nil(t, get(t, store, "a").DeletionTimestamp, "a dry run must not change the stored object")

	_, deleted, err := store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
	require.NoError(t, err)
	assert.False(t, deleted)
	pod := get(t, store, "a").DeepCopy()
	require.NotNil(t, pod.DeletionTimestamp)

	// a subresource store has no DeleteStrategy and must not delete, nor panic
	pod.Finalizers = nil
	status := *store
	status.DeleteStrategy = nil
	_, _, err = status.Update(testContext(), "a", rest.DefaultUpdatedObjectInfo(pod.DeepCopy()), nil, nil, false, &metav1.UpdateOptions{DryRun: dryRunAll})
	require.NoError(t, err)
	requireStored(t, strategy, "a", true)

	_, _, err = update(store, pod, &metav1.UpdateOptions{})
	require.NoError(t, err)
	requireStored(t, strategy, "a", false)
}

type gracefulStrategy struct{ *testStrategy }

func (gracefulStrategy) CheckGracefulDelete(_ context.Context, _ runtime.Object, options *metav1.DeleteOptions) bool {
	if options.GracePeriodSeconds == nil {
		period := int64(30)
		options.GracePeriodSeconds = &period
	}
	return true
}

func TestGracefulDelete(t *testing.T) {
	store, strategy := newTestStore(t)
	strategy.copyOnGet = true
	store.DeleteStrategy = gracefulStrategy{strategy}
	mustCreate(t, store, newPod("a"))

	_, deleted, err := store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{})
	require.NoError(t, err)
	assert.False(t, deleted)
	pod := get(t, store, "a")
	require.NotNil(t, pod.DeletionTimestamp, "the graceful deletion must be stored")
	assert.Equal(t, int64(30), *pod.DeletionGracePeriodSeconds)

	now := int64(0)
	_, deleted, err = store.Delete(testContext(), "a", nil, &metav1.DeleteOptions{GracePeriodSeconds: &now})
	require.NoError(t, err)
	assert.True(t, deleted)
	requireStored(t, strategy, "a", false)
}

func TestDeleteCollection(t *testing.T) {
	store, _ := newTestStore(t)
	for i := range 20 {
		mustCreate(t, store, newPod(fmt.Sprintf("pod-%d", i)))
	}
	store.DeleteCollectionWorkers = 4
	obj, err := store.DeleteCollection(testContext(), nil, &metav1.DeleteOptions{}, &metainternalversion.ListOptions{})
	require.NoError(t, err)
	assert.Len(t, obj.(*example.PodList).Items, 20)

	left, err := store.List(testContext(), nil)
	require.NoError(t, err)
	assert.Empty(t, left.(*example.PodList).Items)
}

// Concurrent updates of the same object must be serialized: every update either
// succeeds or reports a conflict, and none is lost.
func TestConcurrentUpdate(t *testing.T) {
	store, _ := newTestStore(t)
	mustCreate(t, store, newPod("a"))

	const clients = 10
	var wg sync.WaitGroup
	for range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				obj, err := store.Get(testContext(), "a", &metav1.GetOptions{})
				if !assert.NoError(t, err) {
					return
				}
				pod := obj.(*example.Pod).DeepCopy()
				n, _ := strconv.Atoi(pod.Labels["n"])
				pod.Labels = map[string]string{"n": strconv.Itoa(n + 1)}
				_, _, err = store.Update(testContext(), "a", rest.DefaultUpdatedObjectInfo(pod), nil, nil, false, &metav1.UpdateOptions{})
				if err == nil {
					return
				}
				if !assert.True(t, apierrors.IsConflict(err), "got %v", err) {
					return
				}
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, strconv.Itoa(clients), get(t, store, "a").Labels["n"])
}

func TestWatchNotSupported(t *testing.T) {
	store, _ := newTestStore(t)
	_, err := store.Watch(testContext(), &metainternalversion.ListOptions{})
	require.True(t, apierrors.IsMethodNotSupported(err), "got %v", err)
}
