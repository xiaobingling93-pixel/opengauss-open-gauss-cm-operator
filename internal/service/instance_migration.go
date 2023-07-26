package service

import (
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
)

var _ InstanceMigrationInterface = &InstanceMigration{}

type InstanceMigrationInterface interface {
	ReconcileInstanceMigration(gs *gsv1.OpenGaussCluster) error
}

func NewInstanceMigration(client customClient.K8sClient) InstanceMigrationInterface {
	return &InstanceMigration{K8sClient: client}
}

type InstanceMigration struct {
	K8sClient customClient.K8sClient
}

func (s *InstanceMigration) ReconcileInstanceMigration(gs *gsv1.OpenGaussCluster) error {

	instanceMigration := gs.Spec.InstanceMigration
	if util.IsEmptyStruct(instanceMigration) || instanceMigration.Status == util.ImStageSucceed ||
		instanceMigration.Status == util.ImStageFailed {
		return nil
	}
	// delete pod

	// delete pv/pvc

	// pod running 且 不再原主机，标记成功

	return nil
}
