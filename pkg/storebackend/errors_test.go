package storebackend

import (
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestErrorPredicates(t *testing.T) {
	notFound := &StorageError{Code: ErrNotFound, Key: "ns.a", Cause: io.EOF}

	assert.True(t, IsNotFound(notFound))
	assert.True(t, IsNotFound(fmt.Errorf("wrapped: %w", notFound)))
	assert.ErrorIs(t, notFound, io.EOF)
	assert.False(t, IsExist(notFound))
	assert.False(t, IsNotFound(io.EOF))
	assert.False(t, IsNotFound(nil))
	assert.True(t, IsExist(NewAlreadyExistsError("ns.a")))
	assert.True(t, IsInvalidObj(NewInvalidObjError("ns.a", "reason")))
}
