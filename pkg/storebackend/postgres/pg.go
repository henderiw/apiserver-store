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

package postgres

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"reflect"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

func NewStore[T1 any](db *sql.DB, cfg *storebackend.Config) (storebackend.Storer[T1], error) {
	r := &PostgresDB[T1]{
		cfg:  cfg,
		pgdb: &pgdb{},
	}

	err := r.pgdb.Initialize(db, cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize database: %v", err)
	}

	return r, nil
}

type PostgresDB[T1 any] struct {
	cfg  *storebackend.Config
	pgdb *pgdb
}

// Retrieve retrieves data for the given key from the storage
func (r *PostgresDB[T1]) Get(ctx context.Context, key storebackend.Key) (T1, error) {
	var b []byte
	var obj T1
	var ok bool
	b, err := r.pgdb.retrieveData(key, nil) // transaction managed by procedures
	if err != nil {
		return obj, err
	}
	newObj := r.cfg.NewFunc()
	decodeObj, _, err := r.cfg.Codec.Decode(b, nil, newObj)
	if err != nil {
		return obj, err
	}
	obj, ok = decodeObj.(T1)
	if !ok {
		return obj, fmt.Errorf("unexpected object, got: %s", reflect.TypeOf(decodeObj).Name())
	}
	return obj, nil
}

// Retrieve retrieves data for the given key from the storage
func (r *PostgresDB[T1]) List(ctx context.Context, visitorFunc func(context.Context, storebackend.Key, T1)) error {
	rows, err := r.pgdb.retrieveDataList(nil)
	if err != nil {
		return fmt.Errorf("unable to fetch resource list %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		var namespace string
		var b []byte
		if err := rows.Scan(&namespace, &name, &b); err != nil {
			return fmt.Errorf("unable to fetch resource list, failed to scan row: %v", err)
		}

		key := storebackend.Key{
			NamespacedName: types.NamespacedName{
				Namespace: namespace,
				Name:      name,
			},
		}
		newObj := r.cfg.NewFunc()
		decodeObj, _, err := r.cfg.Codec.Decode(b, nil, newObj)
		if err != nil {
			return err
		}
		obj, ok := decodeObj.(T1)
		if !ok {
			return fmt.Errorf("unexpected object, got: %s", reflect.TypeOf(decodeObj).Name())
		}
		if visitorFunc != nil {
			visitorFunc(ctx, key, obj)
		}

	}

	if err := rows.Err(); err != nil {
		return err
	}
	return nil
}

// Create data with the given key in the storage
func (r *PostgresDB[T1]) Create(ctx context.Context, key storebackend.Key, obj T1) error {
	runtimeObj, err := convert(obj)
	if err != nil {
		return err
	}
	buf := new(bytes.Buffer)
	if err := r.cfg.Codec.Encode(runtimeObj, buf); err != nil {
		return err
	}
	return r.pgdb.insertEntry(key, buf.Bytes())
}

// Apply creates or replaces the data with the given key in the storage
func (r *PostgresDB[T1]) Apply(ctx context.Context, key storebackend.Key, obj T1) error {
	return r.Update(ctx, key, obj)
}

// Update data with the given key in the storage
func (r *PostgresDB[T1]) Update(ctx context.Context, key storebackend.Key, obj T1) error {
	runtimeObj, err := convert(obj)
	if err != nil {
		return err
	}

	buf := new(bytes.Buffer)
	if err := r.cfg.Codec.Encode(runtimeObj, buf); err != nil {
		return err
	}

	err = r.pgdb.updateOnConflict(key, buf.Bytes(), nil) // transaction managed by procedures
	if err != nil {
		return err
	}

	return nil
}

// UpdateWithFn updates all entries in one transaction. The rows are locked until all of
// them are updated, so updateFunc must not use the store.
func (r *PostgresDB[T1]) UpdateWithFn(ctx context.Context, updateFunc func(ctx context.Context, key storebackend.Key, obj T1) T1) error {
	if updateFunc == nil {
		return nil
	}
	return r.inTx(ctx, func(tx *sql.Tx) error {
		// The rows have to be read completely before the connection can be used for updates.
		entries, err := r.pgdb.lockDataList(ctx, tx)
		if err != nil {
			return err
		}
		for _, e := range entries {
			obj, err := r.decode(e.data)
			if err != nil {
				return err
			}
			b, err := r.encode(updateFunc(ctx, e.key, obj))
			if err != nil {
				return err
			}
			if err := r.pgdb.updateOnConflict(e.key, b, tx); err != nil {
				return err
			}
		}
		return nil
	})
}

// UpdateWithKeyFn atomically updates an existing entry. The row is locked while
// updateFunc runs, so updateFunc must not use the store.
func (r *PostgresDB[T1]) UpdateWithKeyFn(ctx context.Context, key storebackend.Key, updateFunc func(ctx context.Context, obj T1) T1) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		data, err := r.pgdb.lockData(ctx, tx, key)
		if err != nil {
			return err
		}
		if updateFunc == nil {
			return nil
		}
		obj, err := r.decode(data)
		if err != nil {
			return err
		}
		b, err := r.encode(updateFunc(ctx, obj))
		if err != nil {
			return err
		}
		return r.pgdb.updateOnConflict(key, b, tx)
	})
}

// inTx runs fn in a transaction, and rolls it back when fn fails or panics.
func (r *PostgresDB[T1]) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := r.pgdb.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: false})
	if err != nil {
		return fmt.Errorf("error starting transaction: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *PostgresDB[T1]) decode(b []byte) (T1, error) {
	var obj T1
	decodeObj, _, err := r.cfg.Codec.Decode(b, nil, r.cfg.NewFunc())
	if err != nil {
		return obj, err
	}
	obj, ok := decodeObj.(T1)
	if !ok {
		return obj, fmt.Errorf("unexpected object, got: %T", decodeObj)
	}
	return obj, nil
}

func (r *PostgresDB[T1]) encode(obj T1) ([]byte, error) {
	runtimeObj, err := convert(obj)
	if err != nil {
		return nil, err
	}
	buf := new(bytes.Buffer)
	if err := r.cfg.Codec.Encode(runtimeObj, buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Delete deletes data and key from the storage
func (r *PostgresDB[T1]) Delete(ctx context.Context, key storebackend.Key) error {
	return r.pgdb.delete_entry(key)
}

func convert(obj any) (runtime.Object, error) {
	runtimeObj, ok := obj.(runtime.Object)
	if !ok {
		return nil, fmt.Errorf("unsupported type: %v", reflect.TypeOf(obj))
	}
	return runtimeObj, nil
}
