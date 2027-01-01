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

package postgres_test

import (
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilexec "k8s.io/client-go/util/exec"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/testenv"
)

func noQuery(spec *restoretestv1alpha1.RestoreTestSpec) { spec.Database, spec.Query = "", "" }

// database is one that CloudNativePG has managed in the source for two days.
func database(name string, change func(*cnpgv1.Database)) *cnpgv1.Database {
	db := &cnpgv1.Database{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testenv.Namespace, Name: "db-" + strings.ReplaceAll(name, "_", "-"),
			CreationTimestamp: testenv.Ago(48 * time.Hour),
		},
		Spec:   cnpgv1.DatabaseSpec{ClusterRef: corev1.LocalObjectReference{Name: "source"}, Name: name},
		Status: cnpgv1.DatabaseStatus{Applied: new(true)},
	}
	if change != nil {
		change(db)
	}
	return db
}

func TestScratchClusterOnlyReadsTheBackup(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Reconcile()
	scratch := e.Cluster()
	if len(scratch.Spec.Plugins) != 0 {
		t.Error("the scratch cluster must not write into the backup")
	}
	if got := scratch.Spec.ExternalClusters[0].PluginConfiguration.Parameters["serverName"]; got != "source-r2" {
		t.Errorf("restores from %s, want the current backup source-r2", got)
	}
}

func TestAllDatabases(t *testing.T) {
	sqlError := utilexec.CodeExitError{Err: errors.New("invalid page in block 7"), Code: 1}
	other := func(db *cnpgv1.Database) { db.Spec.ClusterRef.Name = "other" }
	absent := func(db *cnpgv1.Database) { db.Spec.Ensure = cnpgv1.EnsureAbsent }
	fresh := func(db *cnpgv1.Database) { db.CreationTimestamp = metav1.Now() }
	failed := func(db *cnpgv1.Database) { db.Status.Applied = new(false) }

	for name, tc := range map[string]struct {
		managed  []client.Object
		restored map[string]string
		broken   map[string]error
		reason   string
		want     string
	}{
		"all there": {
			managed: []client.Object{database("n8n", nil), database("drova_trips", nil)},
			reason:  restoretestv1alpha1.ReasonPassed,
			want:    "4 databases, 199 tables, 1586 rows",
		},
		"not in the source or not yet in the backup": {
			managed: []client.Object{database("a", other), database("b", absent), database("c", fresh), database("d", failed)},
			reason:  restoretestv1alpha1.ReasonPassed,
			want:    "4 databases, 199 tables, 1586 rows",
		},
		"a name with a space": {
			managed:  []client.Object{database("my wiki", nil)},
			restored: map[string]string{"my wiki": "2 5"},
			reason:   restoretestv1alpha1.ReasonPassed,
			want:     "1 databases, 2 tables, 5 rows",
		},
		"missing": {
			managed: []client.Object{database("keycloak", nil), database("harbor", nil), database("n8n", nil)},
			reason:  restoretestv1alpha1.ReasonCheckFailed,
			want:    "harbor is missing; keycloak is missing",
		},
		"empty": {
			managed:  []client.Object{database("n8n", nil)},
			restored: map[string]string{"n8n": "195 0", "postgres": "0 0"},
			reason:   restoretestv1alpha1.ReasonCheckFailed,
			want:     "n8n is empty",
		},
		"unreadable, and every problem is named": {
			managed: []client.Object{database("keycloak", nil), database("drova_trips", nil)},
			broken:  map[string]error{"drova_trips": sqlError},
			reason:  restoretestv1alpha1.ReasonCheckFailed,
			want:    "drova_trips: invalid page in block 7; keycloak is missing",
		},
		"no data anywhere": {
			restored: map[string]string{"app": "0 0", "postgres": "0 0"},
			reason:   restoretestv1alpha1.ReasonCheckFailed,
			want:     "there is no data in any database",
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := testenv.NewPostgres(t, noQuery, tc.managed...)
			e.SQL.Err = errors.New("there is no query to run")
			if tc.restored != nil {
				e.SQL.Restored = tc.restored
			}
			maps.Copy(e.SQL.Broken, tc.broken)
			e.Reconcile()
			e.Age(5*time.Minute, true)
			e.Reconcile()

			status := e.Want(tc.reason)
			if got := status.Conditions[0].Message; got != tc.want {
				t.Errorf("message = %q, want %q", got, tc.want)
			}
			if len(status.Databases) != len(e.SQL.Restored) {
				t.Errorf("databases = %+v, want all %d", status.Databases, len(e.SQL.Restored))
			}
		})
	}
}

func TestBackupTime(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.SQL.Started = "1798772402"
	e.Reconcile()
	e.Age(5*time.Minute, true)
	e.Reconcile()
	want := time.Date(2027, 1, 1, 3, 0, 2, 0, time.UTC)
	if got := e.Want(restoretestv1alpha1.ReasonPassed).BackupTime; !got.Equal(&metav1.Time{Time: want}) {
		t.Errorf("backup time = %s, want %s", got, want)
	}
}

func TestNotRestorable(t *testing.T) {
	for name, tc := range map[string]struct {
		cluster, class string
	}{
		"class of source keeps": {"source", ""},
		"no class anywhere":     {"plain", ""},
		"volumes would stay":    {"source", "retain"},
		"unknown class":         {"source", "typo"},
		"unknown cluster":       {"typo", "delete"},
		"no backup":             {"plain", "delete"},
	} {
		t.Run(name, func(t *testing.T) {
			plain := &cnpgv1.Cluster{ObjectMeta: metav1.ObjectMeta{Namespace: testenv.Namespace, Name: "plain"}}
			e := testenv.NewPostgres(t, func(spec *restoretestv1alpha1.RestoreTestSpec) {
				spec.Cluster, spec.StorageClass = tc.cluster, tc.class
			}, plain)
			e.Reconcile()
			e.Want(restoretestv1alpha1.ReasonNotRestorable)
			if e.Cluster() != nil {
				t.Error("started a restore that cannot work")
			}
		})
	}
}

func TestUsesStorageClassOfSource(t *testing.T) {
	source := &cnpgv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: testenv.Namespace, Name: "longhorn"},
		Spec: cnpgv1.ClusterSpec{
			StorageConfiguration: cnpgv1.StorageConfiguration{Size: "5Gi", StorageClass: new("delete")},
			Plugins: []cnpgv1.PluginConfiguration{{
				Name: "barman-cloud.cloudnative-pg.io", Parameters: map[string]string{"barmanObjectName": "store"},
			}},
		},
	}
	e := testenv.NewPostgres(t, func(spec *restoretestv1alpha1.RestoreTestSpec) {
		spec.Cluster, spec.StorageClass = "longhorn", ""
	}, source)
	e.Reconcile()
	e.Want(restoretestv1alpha1.ReasonRestoring)
	scratch := e.Cluster().Spec
	if got := *scratch.StorageConfiguration.StorageClass; got != "delete" {
		t.Errorf("storage class = %q, want the one of the source", got)
	}
	if got := scratch.ExternalClusters[0].PluginConfiguration.Parameters["serverName"]; got != "longhorn" {
		t.Errorf("server = %q, want the name of the cluster, like the plugin", got)
	}
}

func TestNetworkIsClosedFirst(t *testing.T) {
	e := testenv.NewPostgres(t, nil)
	e.Reconcile()
	var policy networkingv1.NetworkPolicy
	if !e.Scratch(&policy) {
		t.Fatal("no network policy")
	}
	database, metrics := policy.Spec.Ingress[0], policy.Spec.Ingress[1]
	if policy.Spec.PodSelector.MatchLabels["cnpg.io/cluster"] != testenv.ScratchKey.Name || len(policy.Spec.Ingress) != 2 ||
		len(database.From) != 1 || database.From[0].NamespaceSelector.MatchLabels[corev1.LabelMetadataName] != "cnpg-system" {
		t.Errorf("policy = %+v, want only cnpg-system to reach the database", policy.Spec)
	}
	if len(metrics.Ports) != 1 || metrics.Ports[0].Port.IntValue() != 9187 {
		t.Errorf("ports = %+v, want only the metrics port open to others", metrics.Ports)
	}

	foreign := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: testenv.ScratchKey.Namespace, Name: testenv.ScratchKey.Name},
	}
	e = testenv.NewPostgres(t, nil, foreign)
	if _, err := e.TryReconcile(); err == nil || e.Cluster() != nil {
		t.Errorf("err = %v, want no restore without its own policy", err)
	}
}
