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
	"testing"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
	"github.com/Tim275/restoretest-operator/internal/restore/postgres"
)

// Postgres is a fake cluster with the Postgres cluster "source" that has a backup.
type Postgres struct {
	*Env
	SQL *SQL
}

// NewPostgres creates the cluster. The change is made to the spec before the test starts.
func NewPostgres(
	t *testing.T, change func(*restoretestv1alpha1.RestoreTestSpec), objects ...client.Object,
) *Postgres {
	t.Helper()
	sql := &SQL{
		Output: "3\n", Broken: map[string]error{},
		Restored: map[string]string{"app": "0 0", "drova_trips": "4 10", "n8n": "195 1576", "postgres": "0 0"},
	}
	engines := func(c client.Client) restore.Engines {
		return restore.Engines{Postgres: postgres.Engine{Client: c, Exec: sql.Exec, OperatorNamespace: "cnpg-system"}}
	}
	spec := restoretestv1alpha1.RestoreTestSpec{
		Cluster: "source", Database: "n8n", Query: "SELECT 1", StorageClass: "delete",
	}
	if change != nil {
		change(&spec)
	}
	return &Postgres{Env: New(t, engines, spec, append(objects, source())...), SQL: sql}
}

func source() *cnpgv1.Cluster {
	plugin := func(server string) cnpgv1.PluginConfiguration {
		return cnpgv1.PluginConfiguration{
			Name:       "barman-cloud.cloudnative-pg.io",
			Parameters: map[string]string{"barmanObjectName": "store", "serverName": server},
		}
	}
	old, current := plugin("source-r1"), plugin("source-r2")
	return &cnpgv1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Namespace: Namespace, Name: "source"},
		Spec: cnpgv1.ClusterSpec{
			Instances:            3,
			StorageConfiguration: cnpgv1.StorageConfiguration{Size: "20Gi", StorageClass: new("retain")},
			Plugins:              []cnpgv1.PluginConfiguration{current},
			// where the source itself was once restored from
			ExternalClusters: []cnpgv1.ExternalCluster{{Name: "old", PluginConfiguration: &old}},
		},
		Status: cnpgv1.ClusterStatus{Image: "postgresql:17"},
	}
}

// Cluster returns the scratch cluster, or nil if there is none.
func (p *Postgres) Cluster() *cnpgv1.Cluster {
	p.T.Helper()
	var cluster cnpgv1.Cluster
	if !p.Scratch(&cluster) {
		return nil
	}
	return &cluster
}

// Age makes the scratch cluster look as if it was created some time ago and was ready 3 minutes later.
func (p *Postgres) Age(age time.Duration, ready bool) {
	p.T.Helper()
	cluster := p.Cluster()
	cluster.CreationTimestamp = Ago(age)
	if ready {
		cluster.Status.Conditions = []metav1.Condition{{
			Type: "Ready", Status: metav1.ConditionTrue, LastTransitionTime: Ago(age - 3*time.Minute),
		}}
	}
	p.Save(cluster)
}
