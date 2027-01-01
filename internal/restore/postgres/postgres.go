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

// Package postgres restores the backup of a CloudNativePG cluster.
package postgres

import (
	"context"
	"slices"
	"time"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

const (
	barmanPlugin = "barman-cloud.cloudnative-pg.io"
	clusterLabel = "cnpg.io/cluster"
	metricsPort  = 9187
)

// Engine implements restore.Engine.
type Engine struct {
	Client client.Client
	Exec   kube.Exec
	// OperatorNamespace is where CloudNativePG runs.
	OperatorNamespace string
}

func (e Engine) Empty() client.Object { return &cnpgv1.Cluster{} }

// Build describes a cluster with one instance that starts from the backup of the source.
func (e Engine) Build(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (client.Object, error) {
	var source cnpgv1.Cluster
	err := e.Client.Get(ctx, client.ObjectKey{Namespace: test.Namespace, Name: test.Spec.Cluster}, &source)
	if apierrors.IsNotFound(err) {
		return nil, restore.NotRestorable("cluster " + test.Spec.Cluster + " not found")
	}
	if err != nil {
		return nil, err
	}
	class, err := kube.StorageClass(ctx, e.Client, test, ptr.Deref(source.Spec.StorageConfiguration.StorageClass, ""))
	if err != nil {
		return nil, err
	}
	backup := backupOf(&source)
	if backup == nil {
		return nil, restore.NotRestorable("cluster " + source.Name + " has no backup with the plugin " + barmanPlugin)
	}
	image := source.Status.Image
	if image == "" {
		image = source.Spec.ImageName
	}

	// without Plugins the scratch cluster reads the backup and never writes one
	return &cnpgv1.Cluster{Spec: cnpgv1.ClusterSpec{
		Instances: 1,
		ImageName: image,
		Resources: source.Spec.Resources,
		StorageConfiguration: cnpgv1.StorageConfiguration{
			Size:         source.Spec.StorageConfiguration.Size,
			StorageClass: &class,
		},
		Bootstrap: &cnpgv1.BootstrapConfiguration{
			Recovery: &cnpgv1.BootstrapRecovery{Source: "backup"},
		},
		ExternalClusters: []cnpgv1.ExternalCluster{{Name: "backup", PluginConfiguration: backup}},
	}}, nil
}

// backupOf returns where the source writes its backup, or nil if it writes none.
func backupOf(source *cnpgv1.Cluster) *cnpgv1.PluginConfiguration {
	for _, plugin := range source.Spec.Plugins {
		store := plugin.Parameters["barmanObjectName"]
		if plugin.Name != barmanPlugin || store == "" {
			continue
		}
		server := plugin.Parameters["serverName"]
		if server == "" {
			server = source.Name
		}
		return &cnpgv1.PluginConfiguration{
			Name:       barmanPlugin,
			Parameters: map[string]string{"barmanObjectName": store, "serverName": server},
		}
	}
	return nil
}

func (e Engine) Prepare(ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object) error {
	if err := controllerutil.SetControllerReference(test, scratch, e.Client.Scheme()); err != nil {
		return err
	}
	pods := map[string]string{clusterLabel: scratch.GetName()}
	metrics := networkingv1.NetworkPolicyIngressRule{
		Ports: []networkingv1.NetworkPolicyPort{{Port: new(intstr.FromInt32(metricsPort))}},
	}
	return kube.CloseNetwork(ctx, e.Client, test, pods, kube.FromNamespace(e.OperatorNamespace), metrics)
}

func (e Engine) Ready(scratch client.Object) (time.Time, string) {
	status := scratch.(*cnpgv1.Cluster).Status
	ready := meta.FindStatusCondition(status.Conditions, string(cnpgv1.ConditionClusterReady))
	if ready == nil || ready.Status != metav1.ConditionTrue {
		return time.Time{}, status.Phase
	}
	return ready.LastTransitionTime.Time, ""
}

func (e Engine) Inspect(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, scratch client.Object,
) (restore.Result, error) {
	expected, err := e.expected(ctx, test, scratch.GetCreationTimestamp().Time)
	if err != nil {
		return restore.Result{}, err
	}
	primary := server{exec: e.Exec, namespace: scratch.GetNamespace(), pod: scratch.(*cnpgv1.Cluster).Status.CurrentPrimary}
	return restore.CheckDatabases(ctx, primary, test, expected)
}

// expected returns the databases that CloudNativePG manages in the source and that are old enough for the backup.
func (e Engine) expected(
	ctx context.Context, test *restoretestv1alpha1.RestoreTest, started time.Time,
) ([]string, error) {
	var databases cnpgv1.DatabaseList
	if err := e.Client.List(ctx, &databases, client.InNamespace(test.Namespace)); err != nil {
		return nil, err
	}
	var names []string
	for _, database := range databases.Items {
		ofSource := database.Spec.ClusterRef.Name == test.Spec.Cluster
		exists := database.Spec.Ensure != cnpgv1.EnsureAbsent && ptr.Deref(database.Status.Applied, false)
		age := started.Sub(database.CreationTimestamp.Time)
		if ofSource && exists && age > restore.NewDatabase {
			names = append(names, database.Spec.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

func (e Engine) Remove(ctx context.Context, test *restoretestv1alpha1.RestoreTest) (bool, error) {
	return kube.RemoveScratch(ctx, e.Client, test, e.Empty())
}
