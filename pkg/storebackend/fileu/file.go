/*
Copyright 2024 Nokia.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package fileu

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/henderiw/logger/log"
	"k8s.io/apimachinery/pkg/runtime"
)

const (
	// errors
	NotFound = "not found"
)

func NewStore(cfg *storebackend.Config) (storebackend.UnstructuredStorer, error) {
	if err := ensureDir(cfg.Prefix); err != nil {
		return nil, fmt.Errorf("unable to write data dir: %s", err)
	}
	return &file{
		grPrefix:    fmt.Sprintf("%s_%s", cfg.GroupResource.Group, cfg.GroupResource.Resource),
		objRootPath: cfg.Prefix,
		codec:       cfg.Codec,
		newFunc:     cfg.NewFunc,
	}, nil
}

type file struct {
	m           sync.RWMutex
	grPrefix    string
	objRootPath string
	codec       runtime.Codec
	newFunc     func() runtime.Object
}

// Get returns the entry
func (r *file) Get(ctx context.Context, key storebackend.Key) (runtime.Unstructured, error) {
	r.m.RLock()
	defer r.m.RUnlock()
	return r.readFile(ctx, key)
}

// List visits all entries. The visitor is called without holding the lock, so it can
// use the store.
func (r *file) List(ctx context.Context, visitorFunc func(ctx context.Context, key storebackend.Key, obj runtime.Unstructured)) error {
	log := log.FromContext(ctx)

	entries, err := r.readAll(ctx)
	if err != nil {
		log.Error("cannot list visiting dir failed", "error", err.Error())
		return err
	}
	if visitorFunc != nil {
		for _, e := range entries {
			visitorFunc(ctx, e.key, e.obj)
		}
	}
	return nil
}

// UpdateWithFn updates all entries. updateFunc is called with the store locked, so it
// must not use the store.
func (r *file) UpdateWithFn(ctx context.Context, updateFunc func(ctx context.Context, key storebackend.Key, obj runtime.Unstructured) runtime.Unstructured) error {
	if updateFunc == nil {
		return nil
	}
	r.m.Lock()
	defer r.m.Unlock()

	entries, err := r.visitDir(ctx)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if err := r.writeFile(ctx, e.key, updateFunc(ctx, e.key, e.obj)); err != nil {
			return err
		}
	}
	return nil
}

// UpdateWithKeyFn atomically updates an existing entry. updateFunc is called with the
// store locked, so it must not use the store.
func (r *file) UpdateWithKeyFn(ctx context.Context, key storebackend.Key, updateFunc func(ctx context.Context, obj runtime.Unstructured) runtime.Unstructured) error {
	r.m.Lock()
	defer r.m.Unlock()

	obj, err := r.readFile(ctx, key)
	if err != nil {
		return err
	}
	if updateFunc == nil {
		return nil
	}
	return r.writeFile(ctx, key, updateFunc(ctx, obj))
}

// Create adds the entry, and fails if it already exists
func (r *file) Create(ctx context.Context, key storebackend.Key, data runtime.Unstructured) error {
	r.m.Lock()
	defer r.m.Unlock()

	// Only look at the presence of the file: an entry that cannot be read must not be
	// overwritten.
	if _, err := os.Stat(r.filename(key)); err == nil {
		return storebackend.NewAlreadyExistsError(key.String())
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return r.writeFile(ctx, key, data)
}

// Update creates or replaces the entry
func (r *file) Update(ctx context.Context, key storebackend.Key, data runtime.Unstructured) error {
	r.m.Lock()
	defer r.m.Unlock()
	return r.writeFile(ctx, key, data)
}

// Delete deletes the entry. Deleting an entry that does not exist is not an error.
func (r *file) Delete(_ context.Context, key storebackend.Key) error {
	r.m.Lock()
	defer r.m.Unlock()
	if err := os.Remove(r.filename(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (r *file) readAll(ctx context.Context) ([]entry, error) {
	r.m.RLock()
	defer r.m.RUnlock()
	return r.visitDir(ctx)
}
