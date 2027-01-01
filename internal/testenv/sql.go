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

package testenv

import (
	"context"
	"maps"
	"slices"
	"strings"
)

// SQL is a fake database server. The maps have the name of the database as key.
type SQL struct {
	Restored map[string]string // tables and rows
	Broken   map[string]error  // error while reading, "" is the list of databases
	Checked  map[string]string // output of mariadb-check
	Started  string            // output for the time of the backup
	Output   string            // of the query of the test
	Err      error
	Wait     bool // give no answer
}

// Exec answers the commands that the engines run in the database pod.
func (s *SQL) Exec(ctx context.Context, _, _, _ string, command ...string) (string, error) {
	if s.Wait {
		<-ctx.Done()
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	all := strings.Join(command, " ")
	if strings.Contains(all, "backup_label") || strings.Contains(all, "start_time") {
		return s.Started + "\n", nil
	}
	database := command[4]
	switch {
	case strings.Contains(all, "mariadb-check"):
		return s.Checked[database], nil
	case strings.Contains(all, "FROM pg_database"), strings.Contains(all, "FROM information_schema.schemata"):
		return strings.Join(slices.Sorted(maps.Keys(s.Restored)), "\n") + "\n", s.Broken[""]
	case strings.Contains(all, "FROM pg_class"), strings.Contains(all, "FROM information_schema.tables"):
		return s.Restored[database] + "\n", s.Broken[database]
	}
	return s.Output, s.Err
}
