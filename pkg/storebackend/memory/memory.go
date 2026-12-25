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

package memory

import (
	"context"
	"sync"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
)

const (
	// errors
	NotFound = "not found"
)

func NewStore[T1 any]() storebackend.Storer[T1] {
	return &mem[T1]{
		db: map[storebackend.Key]T1{},
	}
}

type mem[T1 any] struct {
	m  sync.RWMutex
	db map[storebackend.Key]T1
}

// Get return the type
func (r *mem[T1]) Get(ctx context.Context, key storebackend.Key) (T1, error) {
	r.m.RLock()
	defer r.m.RUnlock()

	x, ok := r.db[key]
	if !ok {
		return *new(T1), storebackend.NewNotFoundError(key.String())
	}
	return x, nil
}

func (r *mem[T1]) List(ctx context.Context, visitorFunc func(ctx context.Context, key storebackend.Key, obj T1)) error {
	if visitorFunc == nil {
		return nil
	}
	// Visit a snapshot without holding the lock, so that the visitor can use the store.
	r.m.RLock()
	snapshot := make(map[storebackend.Key]T1, len(r.db))
	for key, obj := range r.db {
		snapshot[key] = obj
	}
	r.m.RUnlock()

	for key, obj := range snapshot {
		visitorFunc(ctx, key, obj)
	}
	return nil
}

func (r *mem[T1]) UpdateWithFn(ctx context.Context, updateFunc func(ctx context.Context, key storebackend.Key, obj T1) T1) error {
	r.m.Lock()
	defer r.m.Unlock()

	for key, obj := range r.db {
		if updateFunc != nil {
			r.db[key] = updateFunc(ctx, key, obj)
		}
	}
	return nil
}

// UpdateWithKeyFn atomically updates an existing entry. updateFunc is called with the
// store locked, so it must not use the store.
func (r *mem[T1]) UpdateWithKeyFn(ctx context.Context, key storebackend.Key, updateFunc func(ctx context.Context, obj T1) T1) error {
	r.m.Lock()
	defer r.m.Unlock()

	obj, ok := r.db[key]
	if !ok {
		return storebackend.NewNotFoundError(key.String())
	}
	if updateFunc != nil {
		r.db[key] = updateFunc(ctx, obj)
	}
	return nil
}

// Create adds the entry, and fails if it already exists
func (r *mem[T1]) Create(_ context.Context, key storebackend.Key, data T1) error {
	r.m.Lock()
	defer r.m.Unlock()

	if _, ok := r.db[key]; ok {
		return storebackend.NewAlreadyExistsError(key.String())
	}
	r.db[key] = data
	return nil
}

// Apply creates or replaces the entry
func (r *mem[T1]) Apply(ctx context.Context, key storebackend.Key, data T1) error {
	return r.Update(ctx, key, data)
}

// Update creates or replaces the entry
func (r *mem[T1]) Update(_ context.Context, key storebackend.Key, data T1) error {
	r.m.Lock()
	defer r.m.Unlock()
	r.db[key] = data
	return nil
}

// Delete deletes the entry. Deleting an entry that does not exist is not an error.
func (r *mem[T1]) Delete(_ context.Context, key storebackend.Key) error {
	r.m.Lock()
	defer r.m.Unlock()
	delete(r.db, key)
	return nil
}
