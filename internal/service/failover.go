package service

import (
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
)

type FailoverInterface interface {
	ReconcileFailover(gs *gsv1.OpenGaussCluster) error
}

type Failover struct {
	K8sClient customClient.K8sClient
}

var _ FailoverInterface = &Failover{}

func NewFailover(client customClient.K8sClient) FailoverInterface {
	return &Failover{K8sClient: client}
}

func (r *Failover) ReconcileFailover(gs *gsv1.OpenGaussCluster) error {

	return nil
}
