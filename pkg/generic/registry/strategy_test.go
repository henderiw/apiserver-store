package registry

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/memory"
	"github.com/stretchr/testify/require"
	metainternalversion "k8s.io/apimachinery/pkg/apis/meta/internalversion"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/apis/example"
	"k8s.io/apiserver/pkg/apis/example/install"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/apiserver/pkg/storage/names"
)

const testNamespace = "ns"

var podResource = schema.GroupResource{Group: example.GroupName, Resource: "pods"}

func testContext() context.Context {
	return genericapirequest.WithNamespace(context.Background(), testNamespace)
}

func testKey(name string) storebackend.Key {
	return storebackend.KeyFromNSN(types.NamespacedName{Namespace: testNamespace, Name: name})
}

// testStrategy stores example Pods. Like a real strategy that uses the memory backend, it
// returns the stored objects themselves.
type testStrategy struct {
	runtime.ObjectTyper
	names.NameGenerator
	storage storebackend.Storer[runtime.Object]
	rv      atomic.Int64

	allowCreateOnUpdate      bool
	allowUnconditionalUpdate bool

	copyOnGet bool // return copies, like the persistent backends

	getErr, createErr, updateErr, deleteErr error

	invoked atomic.Int32 // number of calls to the Invoke functions
}

func (s *testStrategy) NamespaceScoped() bool          { return true }
func (s *testStrategy) AllowCreateOnUpdate() bool      { return s.allowCreateOnUpdate }
func (s *testStrategy) AllowUnconditionalUpdate() bool { return s.allowUnconditionalUpdate }
func (s *testStrategy) Canonicalize(runtime.Object)    {}

func (s *testStrategy) BeginCreate(context.Context) error                                { return nil }
func (s *testStrategy) BeginUpdate(context.Context) error                                { return nil }
func (s *testStrategy) BeginDelete(context.Context) error                                { return nil }
func (s *testStrategy) PrepareForCreate(context.Context, runtime.Object)                 {}
func (s *testStrategy) PrepareForUpdate(context.Context, runtime.Object, runtime.Object) {}
func (s *testStrategy) WarningsOnCreate(context.Context, runtime.Object) []string        { return nil }
func (s *testStrategy) WarningsOnUpdate(context.Context, runtime.Object, runtime.Object) []string {
	return nil
}
func (s *testStrategy) Validate(context.Context, runtime.Object) field.ErrorList { return nil }
func (s *testStrategy) ValidateUpdate(context.Context, runtime.Object, runtime.Object) field.ErrorList {
	return nil
}

func (s *testStrategy) InvokeCreate(_ context.Context, obj runtime.Object, _ bool) (runtime.Object, error) {
	s.invoked.Add(1)
	return obj, nil
}

func (s *testStrategy) InvokeUpdate(_ context.Context, obj, old runtime.Object, _ bool) (runtime.Object, runtime.Object, error) {
	s.invoked.Add(1)
	return obj, old, nil
}

func (s *testStrategy) InvokeDelete(_ context.Context, obj runtime.Object, _ bool) (runtime.Object, error) {
	s.invoked.Add(1)
	return obj, nil
}

func (s *testStrategy) Get(ctx context.Context, key types.NamespacedName) (runtime.Object, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	obj, err := s.storage.Get(ctx, storebackend.KeyFromNSN(key))
	if err != nil {
		return nil, err
	}
	if s.copyOnGet {
		return obj.DeepCopyObject(), nil
	}
	return obj, nil
}

func (s *testStrategy) List(ctx context.Context, _ *metainternalversion.ListOptions) (runtime.Object, error) {
	list := &example.PodList{}
	err := s.storage.List(ctx, func(_ context.Context, _ storebackend.Key, obj runtime.Object) {
		list.Items = append(list.Items, *obj.(*example.Pod).DeepCopy())
	})
	return list, err
}

func (s *testStrategy) Create(ctx context.Context, key types.NamespacedName, obj runtime.Object, dryrun bool) (runtime.Object, error) {
	if s.createErr != nil {
		return nil, s.createErr
	}
	if dryrun {
		return obj, nil
	}
	obj = s.nextVersion(obj)
	return obj, s.storage.Create(ctx, storebackend.KeyFromNSN(key), obj)
}

func (s *testStrategy) Update(ctx context.Context, key types.NamespacedName, obj, _ runtime.Object, dryrun bool) (runtime.Object, error) {
	if s.updateErr != nil {
		return nil, s.updateErr
	}
	if dryrun {
		return obj, nil
	}
	obj = s.nextVersion(obj)
	return obj, s.storage.Update(ctx, storebackend.KeyFromNSN(key), obj)
}

func (s *testStrategy) Delete(ctx context.Context, key types.NamespacedName, obj runtime.Object, dryrun bool) (runtime.Object, error) {
	if s.deleteErr != nil {
		return nil, s.deleteErr
	}
	if dryrun {
		return obj, nil
	}
	return obj, s.storage.Delete(ctx, storebackend.KeyFromNSN(key))
}

func (s *testStrategy) nextVersion(obj runtime.Object) runtime.Object {
	pod := obj.(*example.Pod).DeepCopy()
	pod.ResourceVersion = strconv.FormatInt(s.rv.Add(1), 10)
	return pod
}

func newTestStore(t *testing.T) (*Store, *testStrategy) {
	t.Helper()
	scheme := runtime.NewScheme()
	install.Install(scheme)
	strategy := &testStrategy{
		ObjectTyper:   scheme,
		NameGenerator: names.SimpleNameGenerator,
		storage:       memory.NewStore[runtime.Object](),
	}
	store := &Store{
		NewFunc:                   func() runtime.Object { return &example.Pod{} },
		NewListFunc:               func() runtime.Object { return &example.PodList{} },
		DefaultQualifiedResource:  podResource,
		SingularQualifiedResource: schema.GroupResource{Group: example.GroupName, Resource: "pod"},
		GetStrategy:               strategy,
		ListStrategy:              strategy,
		CreateStrategy:            strategy,
		UpdateStrategy:            strategy,
		DeleteStrategy:            strategy,
		TableConvertor:            rest.NewDefaultTableConvertor(podResource),
		Storage:                   strategy.storage,
	}
	require.NoError(t, store.CompleteWithOptions(&generic.StoreOptions{}))
	return store, strategy
}
