package service

import (
	"fmt"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"time"
)

type SwitchoverInterface interface {
	ReconcileSwitchover(gs *gsv1.OpenGaussCluster, status, sourceMasterPod, targetMasterPod string) error
}

type Switchover struct {
	K8sClient customClient.K8sClient
}

var _ SwitchoverInterface = &Switchover{}

func NewSwitchover(client customClient.K8sClient) SwitchoverInterface {
	return &Switchover{K8sClient: client}
}

func (r *Switchover) ReconcileSwitchover(gs *gsv1.OpenGaussCluster, status, sourceMasterPod, targetMasterPod string) error {
	if status == "" {
		switchover := gs.Spec.Switchover
		sourceMasterPod = switchover.SourceMasterPod
		targetMasterPod = switchover.TargetMasterPod
		status = switchover.Status
	}
	if status == util.Complete || status == "" {
		return nil
	}

	// need switch
	if status == util.NeedSwitch {
		if targetMasterPod == "" {
			status = util.Complete
			klog.Info("TargetMasterPod is nil, don‘t need to switch.")
		} else if sourceMasterPod == targetMasterPod {
			status = util.Complete
			klog.Info("The sourceName and targetName are the same, don‘t need to switch.")
		} else {
			status = util.Switching
			_, err := r.K8sClient.ExecCommand(gs.Namespace, util.SwitchoverCommand, targetMasterPod)
			if err == nil {
				if err = r.updateSwitchoverStatus(gs, status, sourceMasterPod, targetMasterPod); err != nil {
					return err
				}
			}
			time.Sleep(2 * time.Second)
		}

	}

	// waiting for retry
	if status == util.Switching {
		// get primary pod name
		for i := 1; i < 4; i++ {
			sourceName, err := r.K8sClient.GetPrimaryPodName(gs.Namespace, targetMasterPod)
			if sourceName == "" {
				klog.Errorf("get Primary pod name err %s", err)
				return err
			}
			klog.Info(fmt.Sprintf("primary pod name: %s", sourceName))
			if sourceName == targetMasterPod {
				status = util.Complete
				sourceMasterPod = sourceName
				break
			} else {
				time.Sleep(2 * time.Second)
			}
		}
	}
	// update status
	if err := r.updateSwitchoverStatus(gs, status, sourceMasterPod, targetMasterPod); err != nil {
		return err
	}
	return nil
}

func (r *Switchover) updateSwitchoverStatus(gs *gsv1.OpenGaussCluster, status string, sourceMasterPod string, targetMasterPod string) error {
	modifyGs := gs.DeepCopy()
	modifyGs.Spec.Switchover.Status = status
	modifyGs.Spec.Switchover.SourceMasterPod = sourceMasterPod
	modifyGs.Spec.Switchover.TargetMasterPod = targetMasterPod
	if err := r.K8sClient.UpdateOpenGaussClusterObject(modifyGs, gs); err != nil {
		klog.Errorf("update switchover err: %s", err)
		return err
	}
	return nil
}
