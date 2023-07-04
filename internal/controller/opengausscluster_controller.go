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

package controller

import (
	"context"
	"fmt"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	gsv1 "openGauss-operator/api/v1"
	customHandler "openGauss-operator/internal/handler"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	"time"
)

// OpenGaussClusterReconciler reconciles a OpenGaussCluster object
type OpenGaussClusterReconciler struct {
	client.Client
	Scheme  *runtime.Scheme
	handler customHandler.ReconcileHandler
}

//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussclusters,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussclusters/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussclusters/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the OpenGaussCluster object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.14.4/pkg/reconcile
func (r *OpenGaussClusterReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {

	logger := log.FromContext(ctx)
	startTime := time.Now()
	logger.Info("Started syncing OpenGaussCluster ")
	defer func() {
		logger.Info("Finished syncing OpenGaussCluster " + fmt.Sprintf("%s", time.Since(startTime)))
	}()

	// Get CR Object
	gs, err := r.handler.K8sClient.GetOpenGaussCluster(request.NamespacedName)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.Info("OpenGaussCluster resource not found. Ignoring since object must be deleted")
			return reconcile.Result{}, nil
		}
		logger.Error(err, "Failed to get CR")
		return reconcile.Result{}, err
	}

	return r.handler.ReconcileOpenGaussCluster(gs)
}

// SetupWithManager sets up the controller with the Manager.
func (r *OpenGaussClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.handler = *customHandler.NewReconcileHandler(r.Client)
	return ctrl.NewControllerManagedBy(mgr).
		For(&gsv1.OpenGaussCluster{}).
		Owns(&v1.Pod{}).
		Owns(&v1.Service{}).
		Owns(&v1.PersistentVolumeClaim{}).
		Owns(&v1.PersistentVolume{}).
		Owns(&v1.ConfigMap{}).
		Watches(&source.Kind{Type: &gsv1.OpenGaussCluster{}}, handler.Funcs{
			CreateFunc:  nil,
			UpdateFunc:  nil,
			DeleteFunc:  customHandler.OpenGaussClusterDeleteHandler,
			GenericFunc: nil,
		}).
		Watches(&source.Kind{Type: &v1.Pod{}}, handler.Funcs{
			CreateFunc:  nil,
			UpdateFunc:  customHandler.PodUpdateHandler,
			DeleteFunc:  customHandler.PodDeleteHandler,
			GenericFunc: nil,
		}).
		Complete(r)
}
