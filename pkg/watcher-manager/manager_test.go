package watchermanager

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
)

const testTimeout = 10 * time.Second

type watcherFunc func(watch.EventType, runtime.Object) bool

func (f watcherFunc) OnChange(eventType watch.EventType, obj runtime.Object) bool {
	return f(eventType, obj)
}

func ignore(watch.EventType, runtime.Object) bool { return true }

func start(t *testing.T, wm WatcherManager) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		wm.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
}

// send delivers an event. A second call returns after the first event is fully handled.
func send(t *testing.T, wm WatcherManager, eventType watch.EventType) {
	t.Helper()
	select {
	case wm.WatchChan() <- watch.Event{Type: eventType}:
	case <-time.After(testTimeout):
		t.Fatal("timeout sending event")
	}
}

func TestEventsReachAllWatchersInOrder(t *testing.T) {
	wm := New(2)
	start(t, wm)

	var m sync.Mutex
	got := map[int][]watch.EventType{}
	for i := range 2 {
		require.NoError(t, wm.Add(t.Context(), nil, watcherFunc(func(eventType watch.EventType, _ runtime.Object) bool {
			m.Lock()
			defer m.Unlock()
			got[i] = append(got[i], eventType)
			return true
		})))
	}
	want := []watch.EventType{watch.Added, watch.Modified, watch.Deleted}
	for _, eventType := range want {
		send(t, wm, eventType)
	}
	assert.Eventually(t, func() bool {
		m.Lock()
		defer m.Unlock()
		return len(got[0]) == 3 && len(got[1]) == 3
	}, testTimeout, time.Millisecond)
	m.Lock()
	defer m.Unlock()
	assert.Equal(t, map[int][]watch.EventType{0: want, 1: want}, got)
}

func TestWatcherLimit(t *testing.T) {
	wm := New(1)
	ctx, cancel := context.WithCancel(t.Context())
	require.NoError(t, wm.Add(ctx, nil, watcherFunc(ignore)))
	require.Error(t, wm.Add(t.Context(), nil, watcherFunc(ignore)))

	cancel()
	require.NoError(t, wm.Add(t.Context(), nil, watcherFunc(ignore)), "a finished watcher must free its slot")
}

func TestWatcherThatStopsFreesItsSlot(t *testing.T) {
	wm := New(1)
	start(t, wm)
	require.NoError(t, wm.Add(t.Context(), nil, watcherFunc(func(watch.EventType, runtime.Object) bool { return false })))
	send(t, wm, watch.Added)
	send(t, wm, watch.Added)
	require.NoError(t, wm.Add(t.Context(), nil, watcherFunc(ignore)))
}

// Add and the event loop both clean up finished watchers. Freeing a slot twice panics.
func TestConcurrentCleanup(t *testing.T) {
	wm := New(1000)
	start(t, wm)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case wm.WatchChan() <- watch.Event{Type: watch.Added}:
			}
		}
	}()
	var adders sync.WaitGroup
	for range 8 {
		adders.Add(1)
		go func() {
			defer adders.Done()
			for range 500 {
				ctx, cancel := context.WithCancel(context.Background())
				_ = wm.Add(ctx, nil, watcherFunc(ignore))
				cancel()
			}
		}()
	}
	adders.Wait()
	close(stop)
	wg.Wait()
}

func TestStop(t *testing.T) {
	wm := New(1)
	wm.Stop() // before Start it does nothing

	done := make(chan struct{})
	go func() {
		defer close(done)
		wm.Start(context.Background())
	}()
	assert.Eventually(t, func() bool {
		wm.Stop()
		select {
		case <-done:
			return true
		default:
			return false
		}
	}, testTimeout, time.Millisecond)
}
