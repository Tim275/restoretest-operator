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

package kube

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// StorageClass returns the class for the scratch copy, by default the one of the source.
// It must delete its volumes, otherwise every test would leave one behind.
func StorageClass(
	ctx context.Context, c client.Client, test *restoretestv1alpha1.RestoreTest, ofSource string,
) (string, error) {
	name := test.Spec.StorageClass
	if name == "" {
		name = ofSource
	}
	if name == "" {
		return "", restore.NotRestorable("the source names no storage class, set storageClass")
	}

	var class storagev1.StorageClass
	err := c.Get(ctx, client.ObjectKey{Name: name}, &class)
	if apierrors.IsNotFound(err) {
		return "", restore.NotRestorable("storage class " + name + " not found")
	}
	if err != nil {
		return "", err
	}
	if class.ReclaimPolicy != nil && *class.ReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		return "", restore.NotRestorable(
			"storage class " + name + " does not delete its volumes, set storageClass to one that does")
	}
	return name, nil
}

// CloseNetwork lets only the given traffic reach the pods of the scratch copy.
// The policy has the test as owner and stays until the test is deleted.
func CloseNetwork(
	ctx context.Context, c client.Client, test *restoretestv1alpha1.RestoreTest,
	pods map[string]string, allowed ...networkingv1.NetworkPolicyIngressRule,
) error {
	key := restore.ScratchKey(test)
	policy := &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: pods},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     allowed,
		},
	}
	if err := controllerutil.SetControllerReference(test, policy, c.Scheme()); err != nil {
		return err
	}
	err := c.Create(ctx, policy)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}

	var existing networkingv1.NetworkPolicy
	if err := c.Get(ctx, key, &existing); err != nil {
		return err
	}
	if !restore.Owns(test, &existing) {
		return fmt.Errorf("network policy %s does not belong to this test", key.Name)
	}
	return nil
}

// FromNamespace allows traffic from all pods of a namespace.
func FromNamespace(name string) networkingv1.NetworkPolicyIngressRule {
	return networkingv1.NetworkPolicyIngressRule{From: []networkingv1.NetworkPolicyPeer{{
		NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{corev1.LabelMetadataName: name}},
	}}}
}

// RemoveScratch deletes the scratch copy if it belongs to the test, and returns true once it is gone.
// Kubernetes deletes its pods and volumes, because they have it as owner.
func RemoveScratch(
	ctx context.Context, c client.Client, test *restoretestv1alpha1.RestoreTest, scratch client.Object,
) (bool, error) {
	err := c.Get(ctx, restore.ScratchKey(test), scratch)
	if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !restore.Owns(test, scratch) {
		return true, nil
	}
	return false, client.IgnoreNotFound(c.Delete(ctx, scratch))
}
