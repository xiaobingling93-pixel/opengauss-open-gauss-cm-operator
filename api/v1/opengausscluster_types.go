/*
Copyright 2023 ix.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metaV1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// OpenGaussClusterSpec defines the desired state of OpenGaussCluster
type OpenGaussClusterSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// 部署架构: split/merge
	Architecture string `json:"architecture,omitempty"`
	// 网络类型: overlay/underlay
	NetworkType string `json:"networkType,omitempty"`
	// 数据节点数量
	DataNodeNum *int32 `json:"dataNodeNum,omitempty"`
	// true：人工维护，false：operator维护
	Maintenance bool `json:"maintenance,omitempty"`
	// 镜像
	Images ContainerImage `json:"images,omitempty"`
	// gaussDB 资源规格
	DBResources ResourceList `json:"dbResources,omitempty"`
	// gaussDB 存储模板
	DBStorage DBStorageTemplate `json:"dbStorage,omitempty"`
	//#暴露端口,overlay模式下指的是起始端口
	Ports *int32 `json:"ports,omitempty"`
	// 备份恢复
	BackRecovery BackRecoveryTemplate `json:"backRecovery,omitempty"`
	// switchover message
	Switchover SwitchoverMessage `json:"switchover,omitempty"`
	// 备机重建
	StandbyReconstruct StandbyReconstructTemplate `json:"standbyReconstruct,omitempty"`
	// 初始化(gauss账号密码、权限设置)
	IsInit bool `json:"isInit,omitempty"`
	// 集群操作类型
	OperatorType string `json:"operatorType,omitempty"`
	// 节点迁移
	InstanceMigration InstanceMigrationTemplate `json:"instanceMigration,omitempty"`
}

type InstanceMigrationTemplate struct {
	// 迁移节点
	Instance string `json:"instance,omitempty"`
	// 目标主机
	TargetNode string `json:"targetNode,omitempty"`
	// create running succeed failed
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
}

type ClusterOperatorType string

const (
	ClusterPhaseNone        OpenGaussClusterState = ""
	ClusterPhaseCreating                          = "Creating"
	ClusterPhaseRunning                           = "Running"
	ClusterPhaseReconciling                       = "Reconciling"
	ClusterPhaseUpdating                          = "Updating"

	ClusterSwitch         ClusterOperatorType = "Switch"
	ClusterResourceChange                     = "ResourceChange"
	ClusterInstanceChage                      = "InstanceChange"
	ClusterDrainPod                           = "DrainPod"
)

type StandbyReconstructTemplate struct {
	ExecuteInstance string `json:"executeInstance,omitempty"`
	ProblemInstance string `json:"problemInstance,omitempty"`
	// create running succeed failed
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
}

type DBStorageTemplate struct {
	// storageType: localstorage/sharestorage/mix
	StorageType      string            `json:"storageType,omitempty"`
	StorageClassName string            `json:"storageClassName,omitempty"`
	DiskCapacity     resource.Quantity `json:"diskCapacity,omitempty"`
}

type SwitchoverMessage struct {
	SourceMasterPod string `json:"sourceMasterPod,omitempty"`
	TargetMasterPod string `json:"targetMasterPod,omitempty"`
	Status          string `json:"status,omitempty"` // complete   swiching   needSwitch
}

type BackRecoveryTemplate struct {
	Transfer       Transfer       `json:"transfer,omitempty"`
	CronBackupTime string         `json:"cronBackupTime,omitempty"`
	Backups        []PodName      `json:"backups,omitempty"`
	Recoveries     []RecoveryData `json:"recoveries,omitempty"`
}

type PodName string

type RecoveryData struct {
	PodName      string `json:"podName,omitempty"`
	BackFileName string `json:"backFileName,omitempty"`
}

type Transfer struct {
	// 备份文件远端地址
	Address string `json:"address,omitempty"`
	// 备份文件传输方式，目前只支持scp/s3
	Mode string `json:"mode,omitempty"`
}

type ResourceList struct {
	Limits   map[string]resource.Quantity `json:"limits,omitempty"`
	Requests map[string]resource.Quantity `json:"requests,omitempty"`
}

type ContainerImage struct {
	GaussDB             string `json:"gaussDB,omitempty"`
	GaussExporter       string `json:"gaussExporter,omitempty"`
	GaussBackupRecovery string `json:"gaussBackupRecovery,omitempty"`
}

// OpenGaussClusterStatus defines the observed state of OpenGaussCluster
type OpenGaussClusterStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
	State              OpenGaussClusterState   `json:"state,omitempty"`
	Conditions         []OpenGaussPodCondition `json:"conditions,omitempty"`
	CmsConditions      []OpenGaussPodCondition `json:"cmsConditions,omitempty"`
	Replicas           *int32                  `json:"replicas,omitempty"`
	CurrentReplicas    int32                   `json:"currentReplicas,omitempty"`
	CurrentCmsReplicas int32                   `json:"currentCmsReplicas,omitempty"`
	Message            string                  `json:"message,omitempty"`
}

type OpenGaussPodCondition struct {
	Name     string      `json:"name,omitempty"`
	Ip       string      `json:"ip,omitempty"`
	NodeName string      `json:"nodeName,omitempty"`
	NodeIp   string      `json:"nodeIp,omitempty"`
	Phase    v1.PodPhase `json:"phase,omitempty"`
	Message  string      `json:"message,omitempty"`
}

type OpenGaussClusterState string

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status

// OpenGaussCluster is the Schema for the opengaussclusters API
type OpenGaussCluster struct {
	metaV1.TypeMeta   `json:",inline"`
	metaV1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenGaussClusterSpec   `json:"spec,omitempty"`
	Status OpenGaussClusterStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// OpenGaussClusterList contains a list of OpenGaussCluster
type OpenGaussClusterList struct {
	metaV1.TypeMeta `json:",inline"`
	metaV1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenGaussCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&OpenGaussCluster{}, &OpenGaussClusterList{})
}
