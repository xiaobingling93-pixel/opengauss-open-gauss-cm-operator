/*
Copyright 2023 ix.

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

package main

import (
	"flag"
	customClient "openGauss-operator/internal/client"
	"os"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"strconv"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	gsv1 "openGauss-operator/api/v1"
	"openGauss-operator/internal/controller"
	crtl "sigs.k8s.io/controller-runtime/pkg/controller"
	//+kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	utilruntime.Must(gsv1.AddToScheme(scheme))
	//+kubebuilder:scaffold:scheme
}

func main() {
	var metricsAddr string
	var enableLeaderElection bool
	var leaderNamespace string
	var probeAddr string
	var concurrentReconcile string
	var reSyncTime time.Duration
	var operatorName string

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metric endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.StringVar(&leaderNamespace, "leader-namespace", "kube-system", "The lease lock resource namespace.")
	flag.StringVar(&concurrentReconcile, "max-concurrent-reconcile", "10", "The max concurrent reconcile count .")
	flag.DurationVar(&reSyncTime, "re-sync-time", 60*time.Second, "Resync is the base frequency the informers are resynced. ")
	flag.StringVar(&operatorName, "operator-name", "test-930", "The operator name.")

	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()
	controller.SetOperatorName(operatorName)

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                  scheme,
		MetricsBindAddress:      metricsAddr,
		Port:                    9443,
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        operatorName,
		LeaderElectionNamespace: leaderNamespace,
		NewCache: cache.BuilderWithOptions(cache.Options{
			Scheme: scheme,
			Resync: &reSyncTime,
		}),
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "unable to start manager")
		os.Exit(1)
	}
	concurrent, _ := strconv.Atoi(concurrentReconcile)
	crtlOptions := crtl.Options{
		MaxConcurrentReconciles: concurrent,
	}
	if err = (&controller.OpenGaussClusterReconciler{
		K8sClient: customClient.NewK8sClient(mgr.GetClient(), mgr.GetConfig()),
		Scheme:    mgr.GetScheme(),
		Record:    mgr.GetEventRecorderFor("openGauss"),
	}).SetupWithManager(mgr, crtlOptions); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "OpenGaussCluster")
		os.Exit(1)
	}
	if err = (&controller.OpenGaussBackupRecoveryReconciler{
		K8sClient: customClient.NewK8sClient(mgr.GetClient(), mgr.GetConfig()),
		Scheme:    mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "unable to create controller", "controller", "OpenGaussBackupRecovery")
		os.Exit(1)
	}
	//+kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "problem running manager")
		os.Exit(1)
	}
}
