package service

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
)

type ResourceAdjustInterface interface {
	ClusterResourceChange(gs *gsv1.OpenGaussCluster) (bool, error)
}

type ResourceAdjust struct {
	K8sClient  customClient.K8sClient
	switchover SwitchoverInterface
}

var _ ResourceAdjustInterface = &ResourceAdjust{}

func NewResourceAdjust(client customClient.K8sClient, switchover SwitchoverInterface) ResourceAdjustInterface {
	return &ResourceAdjust{
		K8sClient:  client,
		switchover: switchover,
	}
}

func (r *ResourceAdjust) ClusterResourceChange(gs *gsv1.OpenGaussCluster) (bool, error) {

	pods, err := r.K8sClient.GetPodList(gs.Namespace, SetPodsLabelsByType(gs, util.PodTypeDB))
	if err != nil || pods == nil {
		klog.Errorf("ClusterResourceChange: Get db pod list err %s", err)
		return false, err
	}

	var primaryPods []*v1.Pod
	var standbyPods []*v1.Pod
	podsResourceChangeState := make(map[string]bool)
	clusterState := ""
	primaryPodName := ""
	crResources := gs.Spec.DBResources

	for _, value := range pods {
		clusterState = r.isClusterAndPodStateNormal(value)
		if clusterState != util.DnStateNormal {
			return false, nil
		}

		if primaryPodName == "" {
			primary, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, value.Name)
			if err != nil {
				return false, err
			}
			primaryPodName = primary
		}

		if value.Name == primaryPodName {
			primaryPods = append(primaryPods, value)
		} else {
			standbyPods = append(standbyPods, value)
		}

		resources := value.Spec.Containers[0].Resources
		if r.isAdjust(&resources, &crResources) {
			podsResourceChangeState[value.Name] = true
		} else {
			podsResourceChangeState[value.Name] = false
		}
	}

	needChangeResource := false
	for _, v := range podsResourceChangeState {
		if v {
			needChangeResource = v
			break
		}
	}

	if !needChangeResource {
		return true, nil
	}

	// 删除从节点
	isDeletedStandby, err := r.deletePod(standbyPods, podsResourceChangeState)
	if err != nil {
		return false, err
	} else {
		if isDeletedStandby {
			return false, nil
		}
	}

	// 主从切换
	if err := r.switchover.Switchover(gs, standbyPods[0].Name); err != nil {
		return false, err
	}

	// 删除主节点
	isDeletePrimary, err := r.deletePod(primaryPods, podsResourceChangeState)
	if err != nil {
		return false, err
	} else {
		if isDeletePrimary {
			return false, nil
		}
	}
	return true, nil
}

func (r *ResourceAdjust) deletePod(pods []*v1.Pod, podsResourceChangeState map[string]bool) (bool, error) {
	for _, value := range pods {
		if podsResourceChangeState[value.Name] {
			if err := r.K8sClient.DeletePod(value.Name, value.Namespace); err != nil {
				return true, err
			}
			return true, nil
		}
	}
	return false, nil
}

func (r *ResourceAdjust) isClusterAndPodStateNormal(pod *v1.Pod) string {
	if !IsRunningAndReady(pod) {
		return ""
	}

	// Determine if there is a deletiontimestamp flag
	if !pod.DeletionTimestamp.IsZero() {
		return ""
	}

	clusterState, err := r.K8sClient.GetClusterState(pod.Namespace, pod.Name)
	if err != nil {
		return ""
	}
	return clusterState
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
