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
	v1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/service"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	"time"
)

// OpenGaussBackupRecoveryReconciler reconciles a OpenGaussBackupRecovery object
type OpenGaussBackupRecoveryReconciler struct {
	K8sClient      customClient.K8sClient
	Scheme         *runtime.Scheme
	backupRecovery service.BackupRecoveryInterface
}

//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussbackuprecoveries,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussbackuprecoveries/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=gaussdb.gaussdb.middleware.cmos.cn,resources=opengaussbackuprecoveries/finalizers,verbs=update

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the OpenGaussBackupRecovery object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.14.4/pkg/reconcile
func (r *OpenGaussBackupRecoveryReconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {

	logger := log.FromContext(ctx)
	startTime := time.Now()

	// Get OpenGaussBackupRecovery Object
	br, err := r.K8sClient.GetOpenGaussBackupRecovery(request.NamespacedName)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.Info("OpenGaussBackupRecovery resource not found. Ignoring since object must be deleted")
			return reconcile.Result{}, nil
		}
		logger.Error(err, "Failed to get OpenGaussBackupRecovery")
		return reconcile.Result{}, err
	}

	//todo: 临时区分环境
	if br.GetLabels()["ogc-operator-name"] != "test-930" {
		return reconcile.Result{}, nil
	}
	logger.Info("Started syncing OpenGaussBackupRecovery ")
	defer func() {
		if br.GetLabels()["ogc-operator-name"] == "test-930" {
			logger.Info("Finished syncing OpenGaussBackupRecovery " + fmt.Sprintf("%s", time.Since(startTime)))
		}
	}()

	if err := r.backupRecovery.ReconcileBrBackupRecovery(br); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *OpenGaussBackupRecoveryReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.backupRecovery = service.NewBackupRecovery(r.K8sClient)
	return ctrl.NewControllerManagedBy(mgr).
		For(&gsv1.OpenGaussBackupRecovery{}).
		Watches(&source.Kind{Type: &v1.Job{}}, handler.Funcs{
			CreateFunc:  nil,
			UpdateFunc:  JobUpdateHandler,
			DeleteFunc:  nil,
			GenericFunc: nil,
		}).
		Complete(r)
}
