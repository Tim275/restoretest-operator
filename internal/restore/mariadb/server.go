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

package mariadb

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	utilexec "k8s.io/client-go/util/exec"

	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const (
	listDatabases = `SELECT schema_name FROM information_schema.schemata
		WHERE schema_name NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys') ORDER BY schema_name`

	// information_schema only estimates the rows, so this builds one big SELECT COUNT(*) over all tables
	countRows = "SET SESSION group_concat_max_len = 67108864;" +
		"SELECT CONCAT('SELECT COUNT(*), COALESCE(SUM(n), 0) FROM (SELECT 0 AS n FROM DUAL WHERE FALSE'," +
		" COALESCE(GROUP_CONCAT(' UNION ALL SELECT COUNT(*) FROM `', REPLACE(table_name, '`', '``'), '`'" +
		" SEPARATOR ''), ''), ') t') INTO @count" +
		" FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE';" +
		"PREPARE count FROM @count; EXECUTE count"

	// mariadb-backup leaves one of these files in the data, older versions the second
	startScript = `cd /var/lib/mysql && cat mariadb_backup_info xtrabackup_info 2>/dev/null |` +
		` sed -n 's/^start_time = //p'`
	queryScript = `MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb -uroot -NB -D "$1" -e "$2"`
	checkScript = `MYSQL_PWD="$MARIADB_ROOT_PASSWORD" exec mariadb-check -uroot --check --silent --databases "$1"`
)

var (
	// errors from 2000 on come from the client, the server has not answered
	noAnswer = regexp.MustCompile(`(?i)\berror:? 2\d{3}\b`)
	// notes and warnings also show up for tables that are fine
	corrupt = regexp.MustCompile(`(?im)^error\b`)
)

// server is the restored MariaDB, it implements restore.DatabaseServer.
type server struct {
	exec           kube.Exec
	namespace, pod string
}

func (s server) Databases(ctx context.Context) ([]string, error) {
	output, err := s.Query(ctx, "information_schema", listDatabases)
	return restore.Lines(output), err
}

// Count also checks the tables, because counting is content with an index.
func (s server) Count(ctx context.Context, database string) (tables, rows int64, err error) {
	output, err := s.Query(ctx, database, countRows)
	if err != nil {
		return 0, 0, err
	}
	if _, err := fmt.Sscan(output, &tables, &rows); err != nil {
		return 0, 0, restore.QueryError{Err: err}
	}

	report, err := s.run(ctx, checkScript, database)
	if err != nil {
		return 0, 0, err
	}
	if corrupt.MatchString(report) {
		oneLine := strings.Join(strings.Fields(report), " ")
		return 0, 0, restore.QueryError{Err: errors.New(oneLine)}
	}
	return tables, rows, nil
}

// BackupTime takes the time as UTC, the time zone of the containers.
func (s server) BackupTime(ctx context.Context) (time.Time, error) {
	output, err := s.run(ctx, startScript)
	if err != nil {
		return time.Time{}, err
	}
	started, err := time.Parse(time.DateTime, strings.TrimSpace(output))
	if err != nil {
		return time.Time{}, restore.QueryError{Err: err}
	}
	return started, nil
}

func (s server) Query(ctx context.Context, database, sql string) (string, error) {
	return s.run(ctx, queryScript, database, sql)
}

func (s server) run(ctx context.Context, script string, args ...string) (string, error) {
	command := append([]string{"sh", "-c", script, "sh"}, args...)
	output, err := s.exec(ctx, s.namespace, s.pod, "mariadb", command...)
	var exit utilexec.ExitError
	if errors.As(err, &exit) && !noAnswer.MatchString(err.Error()) {
		return "", restore.QueryError{Err: err}
	}
	return output, err
}
