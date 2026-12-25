package memory

import (
	"testing"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/apiserver-store/pkg/storebackend/internal/storetest"
	"k8s.io/apimachinery/pkg/runtime"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(*testing.T) storebackend.Storer[runtime.Object] {
		return NewStore[runtime.Object]()
	})
}
