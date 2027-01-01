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

// The manager connects the parts of the operator and runs it.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"

	// for clusters that are reached through Azure, GCP or OIDC
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	cnpgv1 "github.com/cloudnative-pg/api/pkg/api/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	restoretestv1alpha1 "github.com/Tim275/restoretest-operator/api/v1alpha1"
	"github.com/Tim275/restoretest-operator/internal/controller"
	"github.com/Tim275/restoretest-operator/internal/kube"
	"github.com/Tim275/restoretest-operator/internal/restore"
	"github.com/Tim275/restoretest-operator/internal/restore/mariadb"
	"github.com/Tim275/restoretest-operator/internal/restore/postgres"
	"github.com/Tim275/restoretest-operator/internal/restore/velero"
	// +kubebuilder:scaffold:imports
)

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(cnpgv1.AddToScheme(scheme))
	utilruntime.Must(restoretestv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

type settings struct {
	namespaces       string
	cnpgNamespace    string
	mariadbNamespace string
	leaderElect      bool
	probeAddress     string
	metricsAddress   string
	metricsSecure    bool
	metricsCertPath  string
}

func main() {
	var s settings
	flag.StringVar(&s.namespaces, "namespace", "", "The only namespaces to watch, separated by commas. Empty means all.")
	flag.StringVar(&s.cnpgNamespace, "cnpg-namespace", "cnpg-system", "The namespace of the CloudNativePG operator.")
	flag.StringVar(&s.mariadbNamespace, "mariadb-namespace", "mariadb-operator", "The namespace of the mariadb-operator.")
	flag.BoolVar(&s.leaderElect, "leader-elect", false, "Let only one of several replicas work.")
	flag.StringVar(&s.probeAddress, "health-probe-bind-address", ":8081", "The address of the health probes.")
	flag.StringVar(&s.metricsAddress, "metrics-bind-address", "0", "The address of the metrics, 0 turns them off.")
	flag.BoolVar(&s.metricsSecure, "metrics-secure", true, "Serve the metrics with HTTPS and only to authorized users.")
	flag.StringVar(&s.metricsCertPath, "metrics-cert-path", "",
		"The directory with tls.crt and tls.key for the metrics. Without it the certificate is self-signed.")
	logging := zap.Options{}
	logging.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logging)))

	if err := run(ctrl.SetupSignalHandler(), s); err != nil {
		ctrl.Log.Error(err, "Operator stopped")
		os.Exit(1)
	}
}

// run connects the parts and blocks until the context ends.
func run(ctx context.Context, s settings) error {
	config, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(config, ctrl.Options{
		Scheme:                 scheme,
		NewClient:              kube.NewClient,
		Cache:                  cache.Options{DefaultNamespaces: watched(s.namespaces)},
		Metrics:                metricsOptions(s),
		HealthProbeBindAddress: s.probeAddress,
		LeaderElection:         s.leaderElect,
		LeaderElectionID:       "5e2fc7ae.timourhomelab.org",
		// safe, because the process ends right after the manager
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return fmt.Errorf("create manager: %w", err)
	}
	exec, err := kube.NewExec(config)
	if err != nil {
		return fmt.Errorf("create exec client: %w", err)
	}

	reconciler := &controller.RestoreTestReconciler{
		Client: mgr.GetClient(),
		Engines: restore.Engines{
			Postgres: postgres.Engine{Client: mgr.GetClient(), Exec: exec, OperatorNamespace: s.cnpgNamespace},
			MariaDB:  mariadb.Engine{Client: mgr.GetClient(), Exec: exec, OperatorNamespace: s.mariadbNamespace},
			Velero:   velero.Engine{Client: mgr.GetClient()},
		},
	}
	if err := reconciler.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("create controller: %w", err)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return err
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return err
	}
	return mgr.Start(ctx)
}

// watched returns the namespaces to watch, nil means all.
func watched(namespaces string) map[string]cache.Config {
	if namespaces == "" {
		return nil
	}
	watched := map[string]cache.Config{}
	for namespace := range strings.SplitSeq(namespaces, ",") {
		watched[namespace] = cache.Config{}
	}
	return watched
}

func metricsOptions(s settings) server.Options {
	options := server.Options{
		BindAddress:   s.metricsAddress,
		SecureServing: s.metricsSecure,
		CertDir:       s.metricsCertPath,
		// HTTP/2 has known attacks that use up the server: GHSA-qppj-fm5r-hxr3, GHSA-4374-p667-p6c8
		TLSOpts: []func(*tls.Config){func(config *tls.Config) { config.NextProtos = []string{"http/1.1"} }},
	}
	if s.metricsSecure {
		options.FilterProvider = filters.WithAuthenticationAndAuthorization
	}
	return options
}
