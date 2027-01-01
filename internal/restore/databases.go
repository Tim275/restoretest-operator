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

package restore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
)

// NewDatabase is the age below which a database may still be missing in the backup.
const NewDatabase = 24 * time.Hour

// DatabaseServer is a restored server that answers SQL.
type DatabaseServer interface {
	// Databases returns the names of all restored databases.
	Databases(ctx context.Context) ([]string, error)
	// Count reads a whole database and returns the number of its tables and rows.
	Count(ctx context.Context, database string) (tables, rows int64, err error)
	// Query runs SQL and returns the output.
	Query(ctx context.Context, database, sql string) (string, error)
	// BackupTime returns when the backup was started.
	BackupTime(ctx context.Context) (time.Time, error)
}

// QueryError is an answer of the server. Any other error means that there was no answer.
type QueryError struct{ Err error }

func (e QueryError) Error() string { return e.Err.Error() }

// Lines splits the output of a query. A name may hold spaces.
func Lines(output string) []string {
	return strings.FieldsFunc(output, func(r rune) bool { return r == '\n' })
}

func answered(err error) bool {
	var queryError QueryError
	return errors.As(err, &queryError)
}

// CheckDatabases reads every table in every database. The expected databases must be there and hold data.
func CheckDatabases(
	ctx context.Context, server DatabaseServer, test *restoretestv1alpha1.RestoreTest, expected []string,
) (Result, error) {
	names, err := server.Databases(ctx)
	if err != nil {
		return Result{}, err
	}

	var result Result
	var allTables, allRows int64
	rowsOf := map[string]int64{}
	unreadable := map[string]bool{}
	for _, name := range names {
		tables, rows, err := server.Count(ctx, name)
		if err != nil && !answered(err) {
			return Result{}, err
		}
		if err != nil {
			result.Problems = append(result.Problems, name+": "+err.Error())
			unreadable[name] = true
		}
		rowsOf[name] = rows
		allTables += tables
		allRows += rows
		result.Databases = append(result.Databases,
			restoretestv1alpha1.DatabaseStatus{Name: name, Tables: tables, Rows: rows})
	}
	result.Summary = fmt.Sprintf("%d databases, %d tables, %d rows", len(names), allTables, allRows)

	for _, name := range expected {
		rows, found := rowsOf[name]
		switch {
		case !found:
			result.Problems = append(result.Problems, name+" is missing")
		case rows == 0 && !unreadable[name]:
			result.Problems = append(result.Problems, name+" is empty")
		}
	}
	if allRows == 0 && len(result.Problems) == 0 {
		result.Problems = append(result.Problems, "there is no data in any database")
	}

	problem, err := runQuery(ctx, server, test)
	if err != nil {
		return Result{}, err
	}
	if problem != "" {
		result.Problems = append(result.Problems, problem)
	}

	result.BackupTime, err = server.BackupTime(ctx)
	if err != nil && !answered(err) {
		return Result{}, err
	}
	return result, nil
}

// runQuery runs the query of the test, if there is one. It must return a number from 1.
func runQuery(ctx context.Context, server DatabaseServer, test *restoretestv1alpha1.RestoreTest) (string, error) {
	if test.Spec.Query == "" {
		return "", nil
	}
	output, err := server.Query(ctx, test.Spec.Database, test.Spec.Query)
	if answered(err) {
		return "query: " + err.Error(), nil
	}
	if err != nil {
		return "", err
	}
	output = strings.TrimSpace(output)
	number, err := strconv.ParseInt(output, 10, 64)
	if err != nil || number < 1 {
		return fmt.Sprintf("query returned %q, want a number from 1", output), nil
	}
	return "", nil
}
