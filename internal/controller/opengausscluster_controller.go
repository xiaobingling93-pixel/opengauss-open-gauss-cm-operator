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
	"k8s.io/klog/v2"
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

// OpenGaussClusterReconciler reconciles a OpenGaussCluster object
type OpenGaussClusterReconciler struct {
	K8sClient customClient.K8sClient
	Scheme    *runtime.Scheme

	clusterManagement  service.ClusterManagementInterface
	backupRecovery     service.BackupRecoveryInterface
	switchover         service.SwitchoverInterface
	resourceAdjust     service.ResourceAdjustInterface
	standbyReconstruct service.StandbyReconstructInterface
	instanceMigration  service.InstanceMigrationInterface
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

	// Get OpenGaussCluster Object
	gs, err := r.K8sClient.GetOpenGaussCluster(request.NamespacedName)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.Info("OpenGaussCluster resource not found. Ignoring since object must be deleted")
			return reconcile.Result{}, nil
		}
		logger.Error(err, "Failed to get CR")
		return reconcile.Result{}, err
	}

	if err := r.reconcileOpenGauss(gs); err != nil {
		klog.Error(err)
	}

	return reconcile.Result{}, nil
}
func (r *OpenGaussClusterReconciler) reconcileOpenGauss(gs *gsv1.OpenGaussCluster) error {

	// Skip manual maintenance
	if maintenance := gs.Spec.Maintenance; maintenance {
		klog.Info(fmt.Sprintf("Manual maintenance, Name : %s, Namespace: %s", gs.Name, gs.Namespace))
		return nil
	}
	// todo 待封装
	// 进行集群基础资源检查，不存在则创建
	gsStatus := &gsv1.OpenGaussClusterStatus{}
	if err := r.clusterManagement.ReconcileOpenGaussClusterAndStatus(gs, gsStatus); err != nil {
		return err
	}
	isOperator := gs.Spec.OperatorType != ""
	operatorType := gsv1.ClusterOperatorType(gs.Spec.OperatorType)
	//设置集群状态
	if gs.Status.State == gsv1.ClusterPhaseNone {
		gsStatus.State = gsv1.ClusterPhaseCreating
		gs.Status = *gsStatus
		if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
			return err
		}
		return nil
	} else if isOperator && (gs.Status.State == gsv1.ClusterPhaseRunning || gs.Status.State == gsv1.ClusterPhaseReconciling) {
		gsStatus.State = gsv1.ClusterPhaseUpdating
		gs.Status = *gsStatus
		switch operatorType {
		case gsv1.ClusterSwitch:
			//todo 业务逻辑

			if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
				return err
			}
			return nil
		case gsv1.ClusterResourceChange:
			//todo

			if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
				return err
			}
			return nil
		case gsv1.ClusterInstanceChage:
			//todo

			if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
				return err
			}
			return nil
		case gsv1.ClusterDrainPod:
			//todo

			if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
				return err
			}
			return nil
		default:
			//todo

			return nil
		}
	} else if gs.Status.State != gsv1.ClusterPhaseNone {
		//todo
		//获取集群状态和节点状态，如果ready个数相等 && 集群状态正常，设置guass集群状态 running
		//checkOpenGaussClusterStatus
		ok := (gsStatus.CurrentReplicas == *gs.Spec.DataNodeNum) && (gsStatus.CurrentReplicas == 3) //&&checkOpenGaussClusterStatus
		if ok {
			if isOperator && gs.Status.State == gsv1.ClusterPhaseUpdating {
				//更新CRD,去掉gs 标签，update gs
				gsmodify := gs.DeepCopy()
				switch operatorType {
				case gsv1.ClusterSwitch:
					//todo 判断更新完成

					gsmodify.Spec.OperatorType = ""
					gsmodify.Spec.Switchover.Status = "Complete"
					if err := r.K8sClient.UpdateOpenGaussClusterObject(gsmodify, gs); err != nil {
						return err
					}
					return nil
				case gsv1.ClusterResourceChange:
					//todo 判断更新完成

					return nil
				case gsv1.ClusterInstanceChage:
					//todo 判断更新完成

					return nil
				case gsv1.ClusterDrainPod:
					//todo 判断更新完成
					return nil
				default:
					//todo
					return nil
				}
			}
			gsStatus.State = gsv1.ClusterPhaseRunning
		} else {
			if gs.Status.State == gsv1.ClusterPhaseRunning {
				gsStatus.State = gsv1.ClusterPhaseReconciling
				//10s 增加1次 reconcile
			}
		}
		gs.Status = *gsStatus
		if err := r.clusterManagement.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
			return err
		}
		return nil
	}

	/*	//todo: init后续需要完善，在确定集群状态后，再触发改操作
		if err := r.clusterManagement.InitMsg(gs); err != nil {
			return err
		}

		// 运维
		if err := r.operationAndMaintenance(gs); err != nil {
			return err
		}*/

	// 健康探测

	/*	// 生命周期,更新状态status
		if err := r.clusterManagement.ReconcileOpenGaussCluster(gs); err != nil {
			return err
		}
	*/
	return nil
}

func (r *OpenGaussClusterReconciler) operationAndMaintenance(gs *gsv1.OpenGaussCluster) error {

	// 备份、恢复、定时备份
	if err := r.backupRecovery.ReconcileBackupRecovery(gs); err != nil {
		return err
	}

	// 主从切换
	if err := r.switchover.ReconcileSwitchover(gs, "", "", ""); err != nil {
		return err
	}

	// 资源扩容/缩容
	if err := r.resourceAdjust.ReconcileResourceAdjust(gs); err != nil {
		return err
	}

	// 备机重建
	if err := r.standbyReconstruct.ReconcileStandbyReconstruct(gs); err != nil {
		return err
	}

	// 节点驱逐
	if err := r.instanceMigration.ReconcileInstanceMigration(gs); err != nil {
		return err
	}

	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *OpenGaussClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.clusterManagement = service.NewClusterManagement(r.K8sClient)
	r.backupRecovery = service.NewBackupRecovery(r.K8sClient)
	r.switchover = service.NewSwitchover(r.K8sClient)
	r.resourceAdjust = service.NewResourceAdjust(r.K8sClient, r.switchover)
	r.standbyReconstruct = service.NewStandbyReconstruct(r.K8sClient)
	r.instanceMigration = service.NewInstanceMigration(r.K8sClient)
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
			DeleteFunc:  OpenGaussClusterDeleteHandler,
			GenericFunc: nil,
		}).
		Watches(&source.Kind{Type: &v1.Pod{}}, handler.Funcs{
			CreateFunc:  nil,
			UpdateFunc:  PodUpdateHandler,
			DeleteFunc:  PodDeleteHandler,
			GenericFunc: nil,
		}).
		Complete(r)
}
