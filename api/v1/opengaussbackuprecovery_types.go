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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// OpenGaussBackupRecoverySpec defines the desired state of OpenGaussBackupRecovery
type OpenGaussBackupRecoverySpec struct {
	Transfer   Transfer       `json:"transfer,omitempty"`
	CronBackup CronBackupData `json:"cronBackup,omitempty"`
	Backups    []BrData       `json:"backups,omitempty"`
	Recoveries []BrData       `json:"recoveries,omitempty"`
	Image      string         `json:"image,omitempty"`
}

type BrData struct {
	PodName string `json:"podName,omitempty"`
	//BackupFile string `json:"backupFile,omitempty"`
	JobName string `json:"jobName,omitempty"`
	//// start/stop
	//Instruction string `json:"instruction,omitempty"`
	// status: create/running/succeed/failed
	Status string `json:"status,omitempty"`
}

type CronBackupData struct {
	Time    string `json:"time,omitempty"`
	PodName string `json:"podName,omitempty"`
}

// OpenGaussBackupRecoveryStatus defines the observed state of OpenGaussBackupRecovery
type OpenGaussBackupRecoveryStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
}

//+kubebuilder:object:root=true
//+kubebuilder:subresource:status

// OpenGaussBackupRecovery is the Schema for the opengaussbackuprecoveries API
type OpenGaussBackupRecovery struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   OpenGaussBackupRecoverySpec   `json:"spec,omitempty"`
	Status OpenGaussBackupRecoveryStatus `json:"status,omitempty"`
}

//+kubebuilder:object:root=true

// OpenGaussBackupRecoveryList contains a list of OpenGaussBackupRecovery
type OpenGaussBackupRecoveryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []OpenGaussBackupRecovery `json:"items"`
}

func init() {
	SchemeBuilder.Register(&OpenGaussBackupRecovery{}, &OpenGaussBackupRecoveryList{})
}
