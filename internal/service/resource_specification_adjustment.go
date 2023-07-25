package service

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"time"
)

type ResourceAdjustInterface interface {
	ReconcileResourceAdjust(gs *gsv1.OpenGaussCluster) error
}

type ResourceAdjust struct {
	K8sClient  customClient.K8sClient
	Switchover SwitchoverInterface
}

var _ ResourceAdjustInterface = &ResourceAdjust{}

func NewResourceAdjust(client customClient.K8sClient, switchover SwitchoverInterface) ResourceAdjustInterface {
	return &ResourceAdjust{
		K8sClient:  client,
		Switchover: switchover,
	}
}

func (r *ResourceAdjust) ReconcileResourceAdjust(gs *gsv1.OpenGaussCluster) error {
	if err := r.resourceSpecificationAdjustment(gs); err != nil {
		return err
	}
	return nil
}

func (r *ResourceAdjust) resourceSpecificationAdjustment(gs *gsv1.OpenGaussCluster) error {

	pods, err := r.K8sClient.GetPodList(gs.Namespace, SetPodsLabelsByType(gs, util.PodTypeDB))

	if err != nil || pods == nil {
		klog.Errorf("Resource specification adjustment: Get db pod list err %s", err)
		return err
	}

	pod0 := pods[0]
	crResources := gs.Spec.DBResources

	// Don't need to adjust
	resizePodNum := 0
	for _, value := range pods {
		resources := value.Spec.Containers[0].Resources
		if !r.isAdjust(&resources, &crResources) {
			resizePodNum++
		}
	}
	if resizePodNum == 3 {
		return nil
	}

	// get primary pod name
	primaryPodName, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, pod0.Name)
	if primaryPodName == "" {
		klog.Errorf("get Primary pod name err %s", err)
		return err
	}

	// Need to adjust
	var primaryPod *v1.Pod
	var switchoverPod *v1.Pod
	for _, value := range pods {

		if value.Name == primaryPodName {
			primaryPod = value.DeepCopy()
			continue
		}

		if switchoverPod == nil {
			switchoverPod = value.DeepCopy()
		}

		resources := value.Spec.Containers[0].Resources
		if r.isAdjust(&resources, &crResources) {
			tempPods, err := r.K8sClient.GetPodList(gs.Namespace, SetPodsLabelsByType(gs, util.PodTypeDB))
			adjustFlag := true

			if err != nil || pods == nil {
				klog.Errorf("Resource specification adjustment: Get db pod list err %s", err)
				return err
			}

			replicas := int(*gs.Spec.DataNodeNum)
			if replicas > len(pods) {
				klog.Info("Resource specification adjustment: Insufficient number of pods")
				return nil
			}

			for _, tempPod := range tempPods {
				if tempPod.Status.Phase != util.RUNNING {
					adjustFlag = false
					break
				}
			}

			if adjustFlag {
				// delete standby pod
				if err := r.K8sClient.DeletePod(value.Name, value.Namespace); err != nil {
					return err
				}
				return nil
			}
		}
	}

	// switchover
	for i := 0; i < 10; i++ {
		time.Sleep(20 * time.Second)
		msg, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, switchoverPod.Name)
		if err == nil {
			if primaryPodName == msg {
				if err := r.Switchover.ReconcileSwitchover(gs, util.NeedSwitch, primaryPod.Name, switchoverPod.Name); err != nil {
					return err
				}
				break
			} else {
				continue
			}
		} else {
			return err
		}
	}

	// delete primary pod
	primaryResources := primaryPod.Spec.Containers[0].Resources
	if r.isAdjust(&primaryResources, &crResources) {
		if err := r.K8sClient.DeletePod(primaryPod.Name, primaryPod.Namespace); err != nil {
			return err
		}
	}
	return nil
}

func (r *ResourceAdjust) isAdjust(source *v1.ResourceRequirements, target *gsv1.ResourceList) bool {
	// request
	sourceRequestCpu := source.Requests.Cpu().String()
	sourceRequestMemory := source.Requests.Memory().String()
	tempTargetRequestCpu := target.Requests["cpu"]
	targetRequestCpu := tempTargetRequestCpu.String()
	tempTargetRequestMemory := target.Requests["memory"]
	targetRequestMemory := tempTargetRequestMemory.String()
	// limit
	sourceLimitCpu := source.Limits.Cpu().String()
	sourceLimitMemory := source.Limits.Memory().String()
	tempTargetLimitCpu := target.Limits["cpu"]
	targetLimitCpu := tempTargetLimitCpu.String()
	tempTargetLimitMemroy := target.Limits["memory"]
	targetLimitMemroy := tempTargetLimitMemroy.String()
	if sourceRequestCpu == targetRequestCpu && sourceRequestMemory == targetRequestMemory &&
		sourceLimitCpu == targetLimitCpu && sourceLimitMemory == targetLimitMemroy {
		return false
	}
	return true
}
