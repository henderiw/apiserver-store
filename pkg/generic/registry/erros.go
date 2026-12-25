package registry

import (
	"errors"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// isNotFound reports whether a strategy returned that the object does not exist, either
// as API error or as the error of the storage.
func isNotFound(err error) bool {
	return apierrors.IsNotFound(err) || storebackend.IsNotFound(err)
}

// toAPIError converts an error of a strategy to an API error, so that the client gets the
// proper status code. API errors keep their status; unknown errors are internal errors.
func toAPIError(err error, gr schema.GroupResource, name string) error {
	if err == nil {
		return nil
	}
	if _, ok := err.(apierrors.APIStatus); ok {
		return err
	}
	// The API server does not unwrap errors when it determines the status.
	var apiStatus apierrors.APIStatus
	if errors.As(err, &apiStatus) {
		status := apiStatus.Status()
		status.Message = err.Error()
		return &apierrors.StatusError{ErrStatus: status}
	}
	switch {
	case storebackend.IsNotFound(err):
		return apierrors.NewNotFound(gr, name)
	case storebackend.IsExist(err):
		return apierrors.NewAlreadyExists(gr, name)
	default:
		return apierrors.NewInternalError(err)
	}
}
