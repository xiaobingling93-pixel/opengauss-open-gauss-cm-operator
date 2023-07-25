package service

import (
	"github.com/pkg/errors"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"strconv"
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

		if err := s.judgeNormalStateWithInstance(sr.ExecuteInstance, gs.Namespace); err != nil {

		}
		// 判断ExecuteInstance是否正常，不正常结束

		// 在正常节点执行获取problemInstance的nodeId
		problemInstance := sr.ProblemInstance
		problemInstanceNodeId, err := s.K8sClient.ExecCommand(gs.Namespace, util.ReplaceData(util.CommandGetDataNodeId, problemInstance), executeInstance)
		if err != nil {
			klog.Error("Get Instance Node Id Error: ", err)
			return err
		}
		problemInstanceNodeId = strings.Replace(problemInstanceNodeId, "\n", "", -1)
		nodeId, err := strconv.Atoi(problemInstanceNodeId)
		if err != nil {
			klog.Error("Check Instance Node Id Error: ", err)
			return err
		}
		if nodeId < 1 || nodeId > int(*gs.Spec.DataNodeNum) {
			err = errors.New("Check Instance Node Id Out of range : " + problemInstanceNodeId)
			klog.Error(err)
			return err
		}

		commandStandbyReconstruct := util.ReplaceData(util.CommandStandbyReconstruct, problemInstanceNodeId)
		_, err = s.K8sClient.ExecCommand(gs.Namespace, commandStandbyReconstruct, executeInstance)
		if err != nil {
			modifyGs.Spec.StandbyReconstruct.Status = util.SrStageFailed
			klog.Error(err)
		} else {
			modifyGs.Spec.StandbyReconstruct.Status = util.SrStageSucceed
		}

	}

	// 判断是否需要update cr
	if !isEqualStandbyReconstruct(gs.Spec.StandbyReconstruct, modifyGs.Spec.StandbyReconstruct) {
		if err := s.K8sClient.UpdateOpenGaussClusterObject(modifyGs, gs); err != nil {
			return err
		}
	}

	return nil
}

func (s *StandbyReconstruct) judgeNormalStateWithInstance(instance string, namespace string) error {

	commandGetInstanceStatus := util.ReplaceData(util.CommandGetInstanceStatus, instance)
	executeInstanceState, err := s.K8sClient.ExecCommand(namespace, commandGetInstanceStatus, instance)
	if err != nil {
		return util.ReturnError("Get Instance Status Error: ", err)
	}

	if strings.Replace(executeInstanceState, "\n", "", -1) != util.DnStateNormal {
		err = errors.New("Execute Instance DnState Not Normal : " + executeInstanceState)
		klog.Error(err)
		return err
	}
	return nil
}

func isEqualStandbyReconstruct(old gsv1.StandbyReconstructTemplate, new gsv1.StandbyReconstructTemplate) bool {

	return old.Status == new.Status
}
