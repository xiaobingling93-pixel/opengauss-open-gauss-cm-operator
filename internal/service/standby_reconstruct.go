package service

import (
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"strings"
)

var _ StandbyReconstructInterface = &StandbyReconstruct{}

type StandbyReconstructInterface interface {
	ReconcileStandbyReconstruct(gs *gsv1.OpenGaussCluster) error
}

func NewStandbyReconstruct(client customClient.K8sClient) StandbyReconstructInterface {
	return &StandbyReconstruct{K8sClient: client}
}

type StandbyReconstruct struct {
	K8sClient customClient.K8sClient
}

func (s *StandbyReconstruct) ReconcileStandbyReconstruct(gs *gsv1.OpenGaussCluster) error {

	sr := gs.Spec.StandbyReconstruct
	modifyGs := gs.DeepCopy()
	if util.IsEmptyStruct(sr) || sr.ExecuteInstance == "" || sr.ProblemInstance == "" ||
		sr.Status == "" || sr.Status == util.SrStageFailed || sr.Status == util.SrStageSucceed {
		return nil
	}

	if sr.Status == util.SrStageCreate {
		// 判断ExecuteInstance是否正常，不正常结束
		executeInstance := sr.ExecuteInstance

		execCommand, err := s.K8sClient.ExecCommand(gs.Namespace, util.GetInstanceStatusCommand, executeInstance)
		if err != nil {
			return err
		}
		arr := strings.Fields(execCommand)
		for i, s2 := range arr {
			klog.Info(i)
			klog.Info(s2)

		}
		// 获取problemInstance的nodeId

		// 执行命令（考虑是否能够直接获取结果，或者），修改状态为running
		// 在那个节点执行 执行cm_ctl build -n 2 -D /opengauss/cluster/datanode/dn1 命令

		//modifyGs.Spec.StandbyReconstruct.Status = util.SrStageRunning
		//modifyGs.Spec.StandbyReconstruct.Status = util.SrStageSucceed
	} else if sr.Status == util.SrStageRunning {
		// 判断是否执行结束，后续考虑启动一个携程，每分钟登录从节点，判断是否执行完毕
		// 确定执行完毕后，判断状态，结束备机重建
		// 执行后，如何判断是否执行成功   对于较大数据的命令  可能要等待很久，如何去判断
	}

	// 判断是否需要update cr
	if !isEqualStandbyReconstruct(gs.Spec.StandbyReconstruct, modifyGs.Spec.StandbyReconstruct) {
		if err := s.K8sClient.UpdateOpenGaussClusterObject(modifyGs, gs); err != nil {
			return err
		}
	}

	return nil
}

func isEqualStandbyReconstruct(old gsv1.StandbyReconstructTemplate, new gsv1.StandbyReconstructTemplate) bool {

	return old.Status == new.Status
}
