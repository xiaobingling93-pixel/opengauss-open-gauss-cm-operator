package handler

import (
	"fmt"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	rcSvc "openGauss-operator/internal/service"
	"openGauss-operator/internal/util"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type ReconcileHandler struct {
	K8sClient customClient.K8sClient
	rc        rcSvc.RcSvc
}

func (r *ReconcileHandler) ReconcileOpenGaussCluster(gs *gsv1.OpenGaussCluster) (ctrl.Result, error) {

	// Skip manual maintenance
	if maintenance := gs.Spec.Maintenance; maintenance {
		klog.Info(fmt.Sprintf("Manual maintenance, Name : %s, Namespace: %s", gs.Name, gs.Namespace))
		return ctrl.Result{}, nil
	}

	// Reconcile Pvc/Pv
	if err := r.reconcilePvAndPvc(gs); err != nil {
		return ctrl.Result{}, err
	}

	// Reconcile ConfigMap
	if err := r.reconcileConfigMap(gs); err != nil {
		return ctrl.Result{}, err
	}

	// Reconcile Service
	if err := r.reconcileAllTypeService(gs); err != nil {
		return ctrl.Result{}, err
	}

	// Reconcile Pod
	if err := r.reconcileAllTypePod(gs); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

func (r *ReconcileHandler) reconcileAllTypePod(gs *gsv1.OpenGaussCluster) error {

	architecture := gs.Spec.Architecture
	gsStatus := &gsv1.OpenGaussClusterStatus{}

	// Reconcile db pod
	if err := r.reconcileDbPod(gs, gsStatus); err != nil {
		return err
	}

	// Reconcile cms pod
	if util.ArchitectureSplit == architecture {
		if err := r.reconcileCmsPod(gs, gsStatus); err != nil {
			return err
		}
	}

	// Reconcile exporter pod
	if err := r.reconcileExporterPod(gs); err != nil {
		return err
	}

	// update status
	if err := r.rc.UpdateOpenGaussClusterStatus(gs, gsStatus); err != nil {
		return err
	}

	return nil
}

func (r *ReconcileHandler) reconcileExporterPod(gs *gsv1.OpenGaussCluster) error {

	err, replicaPod := r.K8sClient.GetPod(gs.Namespace, rcSvc.GetExporterPodName(gs.Name))

	if err != nil {
		if errors.IsNotFound(err) {
			replicaPod = rcSvc.NewVersionedExporterPod(gs)
			if err := r.K8sClient.Create(replicaPod); err != nil {
				klog.Errorf("Create exporter pod err %s", err)
				return err
			}
		} else {
			klog.Errorf("Get exporter pod err %s", err)
			return err
		}
	}

	return nil
}

func (r *ReconcileHandler) reconcileCmsPod(gs *gsv1.OpenGaussCluster,
	gsStatus *gsv1.OpenGaussClusterStatus) error {

	cmsConditions := make([]gsv1.OpenGaussPodCondition, util.CmsPodNum)
	gsStatus.CmsConditions = cmsConditions

	err, pods := r.K8sClient.GetPodList(gs.Namespace, rcSvc.SetPodsLabelsByType(gs, util.PodTypeCMS))
	if err != nil {
		klog.Errorf("Get cms pod list err %s", err)
		return err
	}

	replicaCount := util.CmsPodNum
	replicas := make([]*v1.Pod, replicaCount)

	// update pod

	for i := range pods {

		ord, err := rcSvc.GetPodOrdinal(pods[i])
		if err != nil {
			return err
		}

		cmsConditions[ord] = *rcSvc.MakePodCondition(pods[i])

		if rcSvc.IsRunningAndReady(pods[i]) {
			gsStatus.CurrentCmsReplicas++
		}

		if 0 <= ord && ord < replicaCount {
			// if the ordinal of the pod is within the range of the current number of replicas,
			// insert it at the indirection of its ordinal
			replicas[ord] = pods[i]

		} else if ord >= replicaCount {
			// 超出数量的pod删除
			// if the ordinal is greater than the number of replicas add it to the condemned list
			//condemned = append(condemned, pods[i])
		}

	}

	// create pod
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.NewVersionedCmsPod(gs, ord)
		}
	}

	for i := range replicas {
		// isFailed

		// If we find a Pod that has not been created we create the Pod
		if !rcSvc.IsCreated(replicas[i]) {

			if err := r.K8sClient.Create(replicas[i]); err != nil {
				return err
			}

			continue
		}

		// isTerminating

		// !isRunningAndReady

	}

	return nil
}

func (r *ReconcileHandler) reconcileDbPod(gs *gsv1.OpenGaussCluster,
	gsStatus *gsv1.OpenGaussClusterStatus) error {

	conditions := make([]gsv1.OpenGaussPodCondition, *gs.Spec.DataNodeNum)
	gsStatus.Conditions = conditions

	err, pods := r.K8sClient.GetPodList(gs.Namespace, rcSvc.SetPodsLabelsByType(gs, util.PodTypeDB))

	if err != nil {
		klog.Errorf("Get db pod list err %s", err)
		return err
	}

	replicaCount := int(*gs.Spec.DataNodeNum)
	replicas := make([]*v1.Pod, replicaCount)

	for i := range pods {

		ord, err := rcSvc.GetPodOrdinal(pods[i])
		if err != nil {
			return err
		}

		if rcSvc.IsRunningAndReady(pods[i]) {
			gsStatus.CurrentReplicas++
			if err := r.rc.FixedNode(gs, pods[i]); err != nil {
				return err
			}
		}

		// isCreated(pods[i]) && !isTerminating(pods[i]) status.CurrentReplicas++ status.CurrentReplicas++

		if 0 <= ord && ord < replicaCount {
			// if the ordinal of the pod is within the range of the current number of replicas,
			// insert it at the indirection of its ordinal
			conditions[ord] = *rcSvc.MakePodCondition(pods[i])
			replicas[ord] = pods[i]

		} else if ord >= replicaCount {
			// 超出数量的pod删除
			//condemned = append(condemned, pods[i])
		}
	}

	// create pod
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.NewVersionedDbPod(gs, ord)
		}
	}

	for i := range replicas {
		// isFailed

		// If we find a Pod that has not been created we create the Pod
		if !rcSvc.IsCreated(replicas[i]) {
			if err := r.K8sClient.Create(replicas[i]); err != nil {
				return err
			}
			continue
		}

		// isTerminating

		// !isRunningAndReady

	}

	return nil
}

func (r *ReconcileHandler) reconcileAllTypeService(gs *gsv1.OpenGaussCluster) error {

	architecture := gs.Spec.Architecture

	// Reconcile db Service
	if err := r.reconcileDbService(gs); err != nil {
		return err
	}

	// 如果不是拆分跳过 get cm pod 没有填充  cms
	if util.ArchitectureSplit == architecture {
		if err := r.reconcileCmsService(gs); err != nil {
			return err
		}
	}

	return nil
}

func (r *ReconcileHandler) reconcileCmsService(gs *gsv1.OpenGaussCluster) error {

	err, services := r.K8sClient.GetServiceList(gs.Namespace, rcSvc.SetServicesLabelsByType(gs, util.PodTypeCMS))
	if err != nil {
		klog.Errorf("Get cms service list err %s", err)
		return err
	}

	replicaCount := util.CmsPodNum
	replicas := make([]*v1.Service, replicaCount)

	// Proofread data
	for i := range services {
		if ord, err := rcSvc.GetSvcOrdinal(services[i]); 0 <= ord && ord < replicaCount {
			if err != nil {
				return err
			}
			replicas[ord] = services[i]
		}
	}

	// Create Service
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.NewCmsService(gs, ord)
			if err := r.K8sClient.Create(replicas[ord]); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *ReconcileHandler) reconcileDbService(gs *gsv1.OpenGaussCluster) error {

	err, services := r.K8sClient.GetServiceList(gs.Namespace, rcSvc.SetServicesLabelsByType(gs, util.PodTypeDB))
	if err != nil {
		klog.Errorf("Get db service list err %s", err)
		return err
	}

	replicaCount := int(*gs.Spec.DataNodeNum)
	replicas := make([]*v1.Service, replicaCount)

	// Proofread data
	for i := range services {
		if ord, err := rcSvc.GetSvcOrdinal(services[i]); 0 <= ord && ord < replicaCount {
			if err != nil {
				return err
			}
			replicas[ord] = services[i]
		}
	}

	// Create service
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.NewDbService(gs, ord)
			if err := r.K8sClient.Create(replicas[ord]); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *ReconcileHandler) reconcileConfigMap(gs *gsv1.OpenGaussCluster) error {

	err, configMap := r.K8sClient.GetConfigMap(rcSvc.GetClusterXmlConfigMapName(gs.Name), gs.Namespace)

	if err != nil {
		if errors.IsNotFound(err) {
			err, configMap = rcSvc.NewClusterXmlConfigMap(gs)
			if err != nil {
				return err
			}

			if err := r.K8sClient.Create(configMap); err != nil {
				klog.Errorf("Create configMap err %s", err)
				return err
			}
		} else {
			klog.Errorf("Get configMap err %s", err)
			return err
		}
	}

	return nil
}

func (r *ReconcileHandler) reconcilePvAndPvc(gs *gsv1.OpenGaussCluster) error {

	// Reconcile PersistentVolume
	if err := r.reconcilePv(gs); err != nil {
		return err
	}

	// Reconcile PersistentVolumeClaim
	if err := r.reconcilePvc(gs); err != nil {
		return err
	}

	return nil
}

func (r *ReconcileHandler) reconcilePvc(gs *gsv1.OpenGaussCluster) error {
	err, pvcList := r.K8sClient.GetPvcList(gs.Namespace, rcSvc.SetPvAndPvcLabels(gs))
	if err != nil {
		klog.Errorf("Get pv list err %s", err)
		return err
	}

	replicaCount := int(*gs.Spec.DataNodeNum)
	replicas := make([]*v1.PersistentVolumeClaim, replicaCount)

	// Proofread data
	for i := range pvcList {
		if ord, err := rcSvc.GetPvcOrdinal(pvcList[i].Name); 0 <= ord && ord < replicaCount {
			if err != nil {
				return err
			}
			replicas[ord] = pvcList[i]
		}
	}

	// Create PersistentVolumeClaim
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.PersistentVolumeClaim(gs, ord)
			if err := r.K8sClient.Create(replicas[ord]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *ReconcileHandler) reconcilePv(gs *gsv1.OpenGaussCluster) error {

	err, pvList := r.K8sClient.GetPvList(rcSvc.SetPvAndPvcLabels(gs))
	if err != nil {
		klog.Errorf("Get pv list err %s", err)
		return err
	}

	replicaCount := int(*gs.Spec.DataNodeNum)
	replicas := make([]*v1.PersistentVolume, replicaCount)

	// Proofread data
	for i := range pvList {
		if ord, err := rcSvc.GetPvOrdinal(pvList[i].Name); 0 <= ord && ord < replicaCount {
			if err != nil {
				return err
			}
			replicas[ord] = pvList[i]
		}
	}

	// Create PersistentVolume
	for ord := 0; ord < replicaCount; ord++ {
		if replicas[ord] == nil {
			replicas[ord] = rcSvc.NewPersistentVolume(gs, ord)
			if err := r.K8sClient.Create(replicas[ord]); err != nil {
				return err
			}
		}
	}

	return nil
}

func NewReconcileHandler(client client.Client) *ReconcileHandler {
	return &ReconcileHandler{
		K8sClient: customClient.K8sClient{
			Client: client,
		},
		rc: rcSvc.RcSvc{
			K8sClient: customClient.K8sClient{
				Client: client,
			},
		},
	}
}
