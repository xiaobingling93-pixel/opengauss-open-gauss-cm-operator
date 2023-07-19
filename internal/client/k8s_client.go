package client

import (
	"context"
	v12 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	gsv1 "openGauss-operator/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type K8sClient struct {
	client client.Client
}

func NewK8sClient(client client.Client) K8sClient {
	return K8sClient{client: client}
}

func (k *K8sClient) GetOpenGaussCluster(namespacedName types.NamespacedName) (*gsv1.OpenGaussCluster, error) {
	gs := &gsv1.OpenGaussCluster{}

	err := k.client.Get(context.TODO(), namespacedName, gs)

	return gs, err
}

func (k *K8sClient) GetOpenGaussBackupRecovery(namespacedName types.NamespacedName) (*gsv1.OpenGaussBackupRecovery, error) {

	br := &gsv1.OpenGaussBackupRecovery{}

	err := k.client.Get(context.TODO(), namespacedName, br)

	return br, err
}

func (k *K8sClient) GetPvList(labels map[string]string) ([]*v1.PersistentVolume, error) {
	pvList := &v1.PersistentVolumeList{}
	listOpts := []client.ListOption{
		client.MatchingLabels(labels),
	}
	if err := k.client.List(context.TODO(), pvList, listOpts...); err != nil {
		return nil, err
	}

	var pvs []*v1.PersistentVolume
	pvItems := pvList.Items
	for i := range pvItems {
		pvs = append(pvs, &pvItems[i])
	}

	return pvs, nil
}

func (k *K8sClient) GetConfigMap(configMapName string, namespace string) (*v1.ConfigMap, error) {

	configMap := &v1.ConfigMap{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      configMapName,
	}

	if err := k.client.Get(context.TODO(), objectKey, configMap); err != nil {
		return nil, err
	}

	return configMap, nil
}

func (k *K8sClient) GetPvcList(namespace string, labels map[string]string) ([]*v1.PersistentVolumeClaim, error) {
	pvcList := &v1.PersistentVolumeClaimList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.client.List(context.TODO(), pvcList, listOpts...); err != nil {
		return nil, err
	}

	var pvcArray []*v1.PersistentVolumeClaim
	pvcItems := pvcList.Items
	for i := range pvcItems {
		pvcArray = append(pvcArray, &pvcItems[i])
	}

	return pvcArray, nil
}

func (k *K8sClient) Create(obj client.Object) error {

	if err := k.client.Create(context.TODO(), obj); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) GetServiceList(namespace string, labels map[string]string) ([]*v1.Service, error) {
	serviceList := &v1.ServiceList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.client.List(context.TODO(), serviceList, listOpts...); err != nil {
		return nil, err
	}

	var serviceArray []*v1.Service
	serviceItems := serviceList.Items
	for i := range serviceItems {
		serviceArray = append(serviceArray, &serviceItems[i])
	}

	return serviceArray, nil
}

func (k *K8sClient) GetPodList(namespace string, labels map[string]string) ([]*v1.Pod, error) {
	podList := &v1.PodList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.client.List(context.TODO(), podList, listOpts...); err != nil {
		return nil, err
	}

	var podArray []*v1.Pod
	podItems := podList.Items
	for i := range podItems {
		podArray = append(podArray, &podItems[i])
	}

	return podArray, nil
}

func (k *K8sClient) GetPod(namespace string, name string) (*v1.Pod, error) {

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      name,
	}

	pod := &v1.Pod{}
	if err := k.client.Get(context.TODO(), objectKey, pod); err != nil {
		return nil, err
	}

	return pod, nil
}

func (k *K8sClient) GetPv(pvName string, namespace string) (*v1.PersistentVolume, error) {

	pv := &v1.PersistentVolume{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      pvName,
	}

	if err := k.client.Get(context.TODO(), objectKey, pv); err != nil {
		return nil, err
	}

	return pv, nil
}

func (k *K8sClient) PatchPv(modifyPv *v1.PersistentVolume, pv *v1.PersistentVolume) error {

	patch := client.MergeFrom(pv.DeepCopyObject().(client.Object))

	if err := k.client.Patch(context.TODO(), modifyPv, patch); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) UpdateOpenGaussClusterStatus(modifyGs *gsv1.OpenGaussCluster) error {

	if err := k.client.Status().Update(context.TODO(), modifyGs); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) UpdateOpenGaussBackupRecoveryObject(modifyBr *gsv1.OpenGaussBackupRecovery, oldBr *gsv1.OpenGaussBackupRecovery) error {

	patch := client.MergeFrom(oldBr.DeepCopyObject().(client.Object))

	if err := k.client.Patch(context.TODO(), modifyBr, patch); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) UpdateOpenGaussClusterObject(modifyOgc *gsv1.OpenGaussCluster, oldOgc *gsv1.OpenGaussCluster) error {

	patch := client.MergeFrom(oldOgc.DeepCopyObject().(client.Object))

	if err := k.client.Patch(context.TODO(), modifyOgc, patch); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) GetCronJob(cronJobName string, namespace string) (*v12.CronJob, error) {

	cronJob := &v12.CronJob{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      cronJobName,
	}

	if err := k.client.Get(context.TODO(), objectKey, cronJob); err != nil {
		return nil, err
	}

	return cronJob, nil
}

func (k *K8sClient) GetJob(jobName string, namespace string) (*v12.Job, error) {

	job := &v12.Job{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      jobName,
	}

	if err := k.client.Get(context.TODO(), objectKey, job); err != nil {
		return nil, err
	}

	return job, nil
}

func (k *K8sClient) DeleteCronJob(cronJob *v12.CronJob) error {

	err := k.client.Delete(context.TODO(), cronJob)

	if err != nil {
		return err

	}
	return nil
}

func (k *K8sClient) DeleteJob(job *v12.Job) error {

	err := k.client.Delete(context.TODO(), job)

	if err != nil {
		return err

	}
	return nil
}

func (k *K8sClient) PatchCronJob(modifyCj *v12.CronJob, oldCj *v12.CronJob) error {

	patch := client.MergeFrom(oldCj.DeepCopyObject().(client.Object))

	if err := k.client.Patch(context.TODO(), modifyCj, patch); err != nil {
		return err
	}

	return nil
}
