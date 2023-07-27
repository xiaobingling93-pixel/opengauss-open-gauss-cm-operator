package service

import (
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
)

type FailoverInterface interface {
	ReconcileFailover(gs *gsv1.OpenGaussCluster) error
}

type Failover struct {
	K8sClient customClient.K8sClient
}

//var _ FailoverInterface = &Failover{}
//
//func NewFailover(client customClient.K8sClient) FailoverInterface {
//	return &Failover{K8sClient: client}
//}

func (r *Failover) ReconcileFailover(gs *gsv1.OpenGaussCluster) (string, map[string]string, error) {
	pods, err := r.K8sClient.GetPodList(gs.Namespace, SetPodsLabelsByType(gs, util.PodTypeDB))
	var targetPodName string
	podsState := make(map[string]string)

	for i := range pods {
		if pods[i].Status.Phase == util.RUNNING {
			targetPodName = pods[i].Name
		}
	}
	// 获取集群节点类型
	// 获取到主节点，其余都是从节点  （单主的情况）
	//primaryPodName, err := r.K8sClient.GetPrimaryPodName(gs, targetPodName)
	//if err != nil {
	//	return "", podsState, err
	//}

	// 获取集群状态
	clusterState, err := r.K8sClient.GetClusterState(gs.Namespace, targetPodName)
	if err != nil {
		return "", nil, err
	}

	// 获取节点状态
	if clusterState == "Normal" {
		for i := range pods {
			podsState[pods[i].Name] = "Normal"
		}
		return clusterState, podsState, nil
	} else {
		podsState, err := r.K8sClient.GetPodsState(gs.Namespace, targetPodName)
		return clusterState, podsState, err
	}

	// Normal：表示数据库实例可用，且数据有冗余备份。所有进程都在运行，主备关系正常。
	// Degraded：表示数据库实例可用，但数据没有冗余备份。
	// Unavailable：表示数据库实例不可用。
	// 1）
	// 4、集群状态恢复处理
	return "", nil, nil
}
