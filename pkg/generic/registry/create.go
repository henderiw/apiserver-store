package registry

import (
	"context"
	"fmt"

	reststore "github.com/henderiw/apiserver-store/pkg/rest"
	"github.com/henderiw/logger/log"
	"go.opentelemetry.io/otel/trace"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apiserver/pkg/registry/rest"
)

func (r *Store) Create(ctx context.Context, obj runtime.Object, createValidation rest.ValidateObjectFunc, options *metav1.CreateOptions) (runtime.Object, error) {
	ctx, span := r.Tracer.Start(ctx, fmt.Sprintf("%s:create", r.DefaultQualifiedResource.Resource), trace.WithAttributes())
	defer span.End()

	log := log.FromContext(ctx)
	log.Debug("create")

	if r.CreateStrategy == nil {
		return nil, apierrors.NewMethodNotSupported(r.DefaultQualifiedResource, "create")
	}
	if options == nil {
		options = &metav1.CreateOptions{}
	}
	if err := r.CreateStrategy.BeginCreate(ctx); err != nil {
		return nil, err
	}

	if objectMeta, err := meta.Accessor(obj); err != nil {
		return nil, err
	} else {
		// set createTimestamp and set UUID
		rest.FillObjectMetaSystemFields(objectMeta)
		if len(objectMeta.GetGenerateName()) > 0 && len(objectMeta.GetName()) == 0 {
			objectMeta.SetName(r.CreateStrategy.GenerateName(objectMeta.GetGenerateName()))
		}
		objectMeta.SetResourceVersion("0")
	}

	// BeforeCreate ensures that common operations for all resources are performed on creation. It only returns
	// errors that can be converted to api.Status. It invokes PrepareForCreate, then Validate.
	// It returns nil if the object should be created.
	if err := reststore.BeforeCreate(r.CreateStrategy, ctx, obj); err != nil {
		return nil, err
	}
	// at this point we have a fully formed object.  It is time to call the validators that the apiserver
	// handling chain wants to enforce.
	if createValidation != nil {
		if err := createValidation(ctx, obj.DeepCopyObject()); err != nil {
			return nil, err
		}
	}

	name, err := r.ObjectNameFunc(obj)
	if err != nil {
		return nil, err
	}
	key, err := r.KeyFunc(ctx, name)
	if err != nil {
		return nil, err
	}
	qualifiedResource := r.qualifiedResourceFromContext(ctx)

	// Report an existing object before anything is invoked for it. The storage still has
	// to reject duplicates, because this check does not cover concurrent creates.
	if _, err := r.GetStrategy.Get(ctx, key); err == nil {
		return nil, apierrors.NewAlreadyExists(qualifiedResource, name)
	}

	recursion := false
	if len(options.DryRun) == 1 && options.DryRun[0] == "recursion" {
		recursion = true
		options.DryRun = []string{}
	}

	obj, err = r.CreateStrategy.InvokeCreate(ctx, obj, recursion)
	if err != nil {
		return nil, err
	}

	obj, err = r.CreateStrategy.Create(ctx, key, obj, isDryRun(options.DryRun))
	if err != nil {
		return nil, toAPIError(err, qualifiedResource, name)
	}

	// The operation has succeeded.
	return obj, nil
}
