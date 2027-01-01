/*
Copyright 2026.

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
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	utilexec "k8s.io/client-go/util/exec"

	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const (
	listDatabases = `SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate ORDER BY datname`

	// count(t.*) reads the rows themselves, count(*) would be content with an index
	countRows = `SELECT count(*), coalesce(sum((xpath('/row/n/text()', query_to_xml(
		format('SELECT count(t.*) AS n FROM ONLY %s t', oid::regclass), false, true, '')))[1]::text::bigint), 0)
		FROM pg_class WHERE relkind = 'r'
		AND relnamespace NOT IN ('pg_catalog'::regnamespace, 'information_schema'::regnamespace)`

	// Postgres keeps the label of the backup that it was started from
	backupStart = `SELECT extract(epoch FROM substring(
		pg_read_file('backup_label.old', 0, 10000, true) FROM 'START TIME: ([^\n]+)')::timestamptz)::bigint`

	// psql exits with this code if it cannot connect
	noConnection = 2
)

// server is the restored Postgres, it implements restore.DatabaseServer.
type server struct {
	exec           kube.Exec
	namespace, pod string
}

func (s server) Databases(ctx context.Context) ([]string, error) {
	output, err := s.Query(ctx, "postgres", listDatabases)
	return restore.Lines(output), err
}

func (s server) Count(ctx context.Context, database string) (tables, rows int64, err error) {
	output, err := s.Query(ctx, database, countRows)
	if err != nil {
		return 0, 0, err
	}
	if _, err := fmt.Sscan(output, &tables, &rows); err != nil {
		return 0, 0, restore.QueryError{Err: err}
	}
	return tables, rows, nil
}

func (s server) BackupTime(ctx context.Context) (time.Time, error) {
	output, err := s.Query(ctx, "postgres", backupStart)
	if err != nil {
		return time.Time{}, err
	}
	seconds, err := strconv.ParseInt(strings.TrimSpace(output), 10, 64)
	if err != nil {
		return time.Time{}, restore.QueryError{Err: err}
	}
	return time.Unix(seconds, 0), nil
}

func (s server) Query(ctx context.Context, database, sql string) (string, error) {
	output, err := s.exec(ctx, s.namespace, s.pod, "postgres",
		"psql", "-U", "postgres", "-d", database, "-AtX", "-F", " ", "-v", "ON_ERROR_STOP=1", "-c", sql)
	var exit utilexec.ExitError
	if errors.As(err, &exit) && exit.ExitStatus() != noConnection {
		return "", restore.QueryError{Err: err}
	}
	return output, err
}
