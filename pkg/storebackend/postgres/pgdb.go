package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/henderiw/apiserver-store/pkg/storebackend"
	"github.com/lib/pq"
)

const (
	_SETUP    = "setup.sql"
	qSchemaIf = "CALL check_and_create_schema($1, $2)"
	qTableIf  = "CALL create_table_in_schema($1, $2, $3)"
	qEntry    = "CALL retrieve_data($1, $2, $3, $4, $5)"
	qEntries  = "SELECT * FROM retrieve_data_list($1, $2)"
	qInsert   = "CALL insert_entry($1, $2, $3, $4, $5)"
	qUpdate   = "CALL update_entry($1, $2, $3, $4, $5)"
	qdelete   = "CALL delete_entry($1, $2, $3 ,$4)"

	// uniqueKeyViolation is raised by insert_entry
	uniqueKeyViolation = "U0001"
)

var tableRegex = regexp.MustCompile(`([A-Z])`)

//go:embed storedp/setup.sql
var setup embed.FS

type pgdb struct {
	db     *sql.DB
	schema string
	table  string
}

func (p *pgdb) Initialize(db *sql.DB, cfg *storebackend.Config) error {
	// check if connection is alive.
	err := db.Ping()
	if err != nil {
		return fmt.Errorf("failed to connect to the database: %v", err)
	}

	p.schema = convert_to_schema(cfg.GroupResource.Group)
	p.table = convert_to_table(cfg.GroupResource.Resource)
	p.db = db

	err = p.setup()
	if err != nil {
		return fmt.Errorf("unable to setup postgres db for storage. %v", err)
	}

	_, err = p.createGroupSchema()
	if err != nil {
		return fmt.Errorf("unable to setup db schema for group %s. %v", p.schema, err)
	}

	_, err = p.createResourceTable()
	if err != nil {
		return fmt.Errorf("unable to setup table for resource %s. %v", p.table, err)
	}

	return nil
}

func (p *pgdb) setup() error {
	scriptPath := filepath.Join("storedp", _SETUP)
	content, err := setup.ReadFile(scriptPath)
	if err != nil {
		return fmt.Errorf("failed to read setup file: %v", err)
	}
	_, err = p.db.Exec(string(content))
	if err != nil {
		return fmt.Errorf("failed to execute setup: %v", err)
	}
	return nil
}

func (p *pgdb) createGroupSchema() (bool, error) {
	var created bool
	err := p.db.QueryRow(qSchemaIf, p.schema, created).Scan(&created)
	if err != nil {
		return false, fmt.Errorf("unable to check pg schema for resource: %v", err)
	}

	return created, nil
}

func (p *pgdb) createResourceTable() (bool, error) {
	var created bool
	err := p.db.QueryRow(qTableIf, p.schema, p.table, created).Scan(&created)
	if err != nil {
		return false, fmt.Errorf("failed to create resource for table %s: %v", p.table, err)
	}
	return created, nil
}

func (p *pgdb) retrieveData(key storebackend.Key, tx *sql.Tx) ([]byte, error) {
	var data []byte
	var err error
	if tx != nil {
		err = tx.QueryRow(qEntry, p.schema, p.table, key.Namespace, key.Name, data).Scan(&data)
	} else {
		err = p.db.QueryRow(qEntry, p.schema, p.table, key.Namespace, key.Name, data).Scan(&data)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to call retrieve data for resource: %s name: %s error %v", p.table, key.Name, err)
	}
	if data == nil {
		return nil, storebackend.NewNotFoundError(key.String())
	}
	return data, nil
}

func (p *pgdb) retrieveDataList(tx *sql.Tx) (*sql.Rows, error) {
	var err error
	var rows *sql.Rows
	if tx != nil {
		rows, err = tx.Query(qEntries, p.schema, p.table)
	} else {
		rows, err = p.db.Query(qEntries, p.schema, p.table)
	}

	if err != nil {
		return nil, fmt.Errorf("failed fetch entries for resource %v: error %v", p.table, err)
	}

	return rows, nil
}

func (p *pgdb) insertEntry(key storebackend.Key, data []byte) error {
	_, err := p.db.Exec(qInsert, p.schema, p.table, key.Namespace, key.Name, data)
	var pgErr *pq.Error
	if errors.As(err, &pgErr) && pgErr.Code == uniqueKeyViolation {
		return &storebackend.StorageError{Code: storebackend.ErrAlreadyExists, Key: key.String(), Cause: err}
	}
	return err
}

type entry struct {
	key  storebackend.Key
	data []byte
}

func (p *pgdb) tableName() string {
	return pq.QuoteIdentifier(p.schema) + "." + pq.QuoteIdentifier(p.table)
}

// lockData returns the data of key and locks the row until the end of the transaction.
func (p *pgdb) lockData(ctx context.Context, tx *sql.Tx, key storebackend.Key) ([]byte, error) {
	var data []byte
	err := tx.QueryRowContext(ctx,
		"SELECT data FROM "+p.tableName()+" WHERE namespace = $1 AND name = $2 FOR UPDATE",
		key.Namespace, key.Name).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, &storebackend.StorageError{Code: storebackend.ErrNotFound, Key: key.String(), Cause: err}
	}
	return data, err
}

// lockDataList returns all entries and locks them until the end of the transaction. The
// order is fixed, so that concurrent calls do not deadlock.
func (p *pgdb) lockDataList(ctx context.Context, tx *sql.Tx) ([]entry, error) {
	rows, err := tx.QueryContext(ctx,
		"SELECT namespace, name, data FROM "+p.tableName()+" ORDER BY namespace, name FOR UPDATE")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var entries []entry
	for rows.Next() {
		var e entry
		if err := rows.Scan(&e.key.Namespace, &e.key.Name, &e.data); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

func (p *pgdb) updateOnConflict(key storebackend.Key, data []byte, tx *sql.Tx) error {
	var err error
	if tx != nil {
		_, err = tx.Exec(qUpdate, p.schema, p.table, key.Namespace, key.Name, data)
	} else {
		_, err = p.db.Exec(qUpdate, p.schema, p.table, key.Namespace, key.Name, data)
	}

	if err != nil {
		return err
	}
	return nil
}

func (p *pgdb) delete_entry(key storebackend.Key) error {
	_, err := p.db.Exec(qdelete, p.schema, p.table, key.Namespace, key.Name)
	if err != nil {
		return err
	}
	return nil
}

// Valid API Groups  ******* Invalid API Groups  ***** PG (Valid)
// gnmic.dev	              gnmic_dev          	   gnmic_dev
// example.com	              Example.Com              example_com
// k8s.io	                  k8s..io                  k8s__io
// networking.k8s.io	      ne tworking.k8s.io       ne_tworking.k8s.io
func convert_to_table(resource string) string {
	// Regular expression to insert an underscore before each uppercase letter (except the first)
	snake := tableRegex.ReplaceAllString(resource, "_$1")
	// Convert to lowercase and remove leading underscore if present
	return strings.TrimPrefix(strings.ToLower(snake), "_")
}

// K8s group is a valid DNS name. Except '.' rest of the charset are valid in pg schema.
func convert_to_schema(group string) string {
	return strings.ReplaceAll(group, ".", "_")
}
