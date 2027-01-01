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

package controller_test

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
)

// These specs ask a real API server whether it accepts a RestoreTest.
var _ = Describe("RestoreTest schema", func() {
	newTest := func(name string) *restoretestv1alpha1.RestoreTest {
		return &restoretestv1alpha1.RestoreTest{
			ObjectMeta: metav1.ObjectMeta{Namespace: "default", Name: name},
			Spec: restoretestv1alpha1.RestoreTestSpec{
				Cluster: "postgres", Database: "n8n", Query: "SELECT 1", StorageClass: "delete",
			},
		}
	}

	It("rejects a database without a query", func() {
		test := newTest("half")
		test.Spec.Query = ""
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("set database and query together")))
	})

	It("wants exactly one kind of backup", func() {
		test := newTest("two")
		test.Spec.PhysicalBackup = "backup"
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("set one of cluster, physicalBackup and veleroSchedule")))
		test = newTest("none")
		test.Spec = restoretestv1alpha1.RestoreTestSpec{}
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("set one of cluster, physicalBackup and veleroSchedule")))
	})

	It("keeps the kind of backup", func() {
		test := newTest("switch")
		Expect(k8sClient.Create(ctx, test)).To(Succeed())
		test.Spec.Cluster = "other"
		Expect(k8sClient.Update(ctx, test)).To(Succeed())
		test.Spec.Cluster, test.Spec.PhysicalBackup = "", "backup"
		Expect(k8sClient.Update(ctx, test)).To(MatchError(ContainSubstring("create a new RestoreTest")))
	})

	It("takes the settings of Velero only together", func() {
		test := newTest("velero")
		test.Spec = restoretestv1alpha1.RestoreTestSpec{VeleroSchedule: "nightly", Namespaces: []string{"wiki"}}
		Expect(k8sClient.Create(ctx, test)).To(Succeed())
		test.Spec = restoretestv1alpha1.RestoreTestSpec{Cluster: "postgres"}
		Expect(k8sClient.Update(ctx, test)).To(MatchError(ContainSubstring("create a new RestoreTest")))

		test = newTest("velero-query")
		test.Spec.Cluster, test.Spec.StorageClass, test.Spec.VeleroSchedule = "", "", "nightly"
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("neither query nor storageClass")))

		test = newTest("namespaces")
		test.Spec.Namespaces = []string{"wiki"}
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("namespaces needs veleroSchedule")))
	})

	It("takes one check for each volume of Velero", func() {
		check := restoretestv1alpha1.VolumeCheck{Namespace: "wiki", Claim: "data", Image: "busybox:1", Command: []string{"true"}}
		test := newTest("checks-postgres")
		test.Spec.VolumeChecks = []restoretestv1alpha1.VolumeCheck{check}
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("volumeChecks needs veleroSchedule")))

		test = newTest("checks")
		test.Spec = restoretestv1alpha1.RestoreTestSpec{
			VeleroSchedule: "nightly", VolumeChecks: []restoretestv1alpha1.VolumeCheck{check, check},
		}
		Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("Duplicate value")))
		test.Spec.VolumeChecks = test.Spec.VolumeChecks[:1]
		Expect(k8sClient.Create(ctx, test)).To(Succeed())
	})

	It("takes no time below a minute", func() {
		for name, spec := range map[string]restoretestv1alpha1.RestoreTestSpec{
			"age":     {Cluster: "postgres", MaxBackupAge: &metav1.Duration{Duration: 59 * time.Second}},
			"timeout": {Cluster: "postgres", Timeout: &metav1.Duration{}},
		} {
			test := newTest("too-short-" + name)
			test.Spec = spec
			Expect(k8sClient.Create(ctx, test)).To(MatchError(ContainSubstring("must be at least 1m")))
			test.Spec.MaxBackupAge = &metav1.Duration{Duration: 26 * time.Hour}
			test.Spec.Timeout = &metav1.Duration{Duration: 90 * time.Minute}
			Expect(k8sClient.Create(ctx, test)).To(Succeed())
		}
	})

	It("keeps its spec as it was written", func() {
		written := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "restoretest.timourhomelab.org/v1alpha1", "kind": "RestoreTest",
			"metadata": map[string]any{"namespace": "default", "name": "written"},
			"spec":     map[string]any{"veleroSchedule": "nightly", "maxBackupAge": "26h"},
		}}
		Expect(k8sClient.Create(ctx, written)).To(Succeed())
		for _, change := range []func(client.Object, string) bool{
			controllerutil.AddFinalizer, controllerutil.RemoveFinalizer,
		} {
			var test restoretestv1alpha1.RestoreTest
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(written), &test)).To(Succeed())
			Expect(restore.PatchFinalizer(ctx, k8sClient, &test, change)).To(Succeed())
			Expect(test.Generation).To(BeEquivalentTo(1), "a new generation starts the test again")
		}
	})

	It("is never read from a cache", func() {
		test := newTest("cached")
		Expect(k8sClient.Create(ctx, test)).To(Succeed())
		empty := fake.NewClientBuilder().WithScheme(scheme.Scheme).Build() // a cache that is behind
		c, err := kube.NewClient(cfg, client.Options{Scheme: scheme.Scheme, Cache: &client.CacheOptions{Reader: empty}})
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Get(ctx, client.ObjectKeyFromObject(test), test)).To(Succeed())
	})

	It("accepts a test that only names a cluster", func() {
		test := newTest("minimal")
		test.Spec = restoretestv1alpha1.RestoreTestSpec{Cluster: "postgres"}
		Expect(k8sClient.Create(ctx, test)).To(Succeed())
	})
})
