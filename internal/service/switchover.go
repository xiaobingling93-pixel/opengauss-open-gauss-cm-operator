package service

import (
	"errors"
	"fmt"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
)

type SwitchoverInterface interface {
	Switchover(gs *gsv1.OpenGaussCluster, targetMasterPod string) error
}

type Switchover struct {
	K8sClient customClient.K8sClient
}

var _ SwitchoverInterface = &Switchover{}

func NewSwitchover(client customClient.K8sClient) SwitchoverInterface {
	return &Switchover{K8sClient: client}
}

func (r *Switchover) Switchover(gs *gsv1.OpenGaussCluster, targetMasterPod string) error {
	if targetMasterPod == "" {
		switchover := gs.Spec.Switchover
		targetMasterPod = switchover.TargetMasterPod
	}

	if targetMasterPod == "" {
		klog.Error("TargetMasterPod is nil, don‘t need to switch.")
		return nil
	} else {
		sourceName, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, targetMasterPod)
		klog.Info(fmt.Sprintf("primary pod name: %s", sourceName))
		if err != nil {
			return err
		}
		if sourceName == targetMasterPod {
			return nil
		}
		_, err = r.K8sClient.ExecCommand(gs.Namespace, util.Command(util.CommandSwitchover), targetMasterPod)
		if err != nil {
			return err
		}
		return nil
	}

	//for i := 1; i < 4; i++ {
	//	sourceName, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, targetMasterPod)
	//	klog.Info(fmt.Sprintf("primary pod name: %s", sourceName))
	//	if err != nil {
	//		return err
	//	}
	//	if sourceName == targetMasterPod {
	//		return nil
	//	} else {
	//		time.Sleep(2 * time.Second)
	//	}
	//}
	return errors.New("switchover failed!")
}

//func (r *Switchover) updateSwitchoverStatus(gs *gsv1.OpenGaussCluster, status string, sourceMasterPod string, targetMasterPod string) error {
//	modifyGs := gs.DeepCopy()
//	modifyGs.Spec.Switchover.Status = status
//	modifyGs.Spec.Switchover.SourceMasterPod = sourceMasterPod
//	modifyGs.Spec.Switchover.TargetMasterPod = targetMasterPod
//	if err := r.K8sClient.UpdateOpenGaussClusterObject(modifyGs, gs); err != nil {
//		klog.Errorf("update switchover err: %s", err)
//		return err
//	}
//	return nil
//}
