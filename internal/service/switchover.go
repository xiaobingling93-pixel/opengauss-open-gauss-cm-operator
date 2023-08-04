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
	switchover := gs.Spec.Switchover
	status := switchover.Status

	if status != util.SOBegin {
		return nil
	}

	if targetMasterPod == "" {
		if switchover.TargetMasterPod == "" {
			klog.Error("TargetMasterPod is nil, don‘t need to switch.")
			return nil
		}
		targetMasterPod = switchover.TargetMasterPod
	}

	sourceName, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, targetMasterPod)
	klog.Info(fmt.Sprintf("Primary pod name: %s", sourceName))
	if err != nil {
		status = util.SOFailed
		return err
	}
	if sourceName == targetMasterPod {
		klog.Info("Current primary pod is equal to the target primary pod ,don't need to switch.")
		return nil
	}
	_, err = r.K8sClient.ExecCommand(gs.Namespace, util.Command(util.CommandSwitchover), targetMasterPod)
	if err != nil {
		status = util.SOFailed
		return err
	}
	status = util.SOComplete
	modifyGs := gs.DeepCopy()
	modifyGs.Spec.Switchover.Status = status
	if err := r.K8sClient.UpdateOpenGaussClusterObject(modifyGs, gs); err != nil {
		klog.Error(util.ReturnError("Switchover update gs error:", err))
	}
	return nil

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
