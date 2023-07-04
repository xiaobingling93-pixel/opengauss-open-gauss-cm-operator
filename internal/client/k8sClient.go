package client

import (
	"context"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	gsv1 "openGauss-operator/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type K8sClient struct {
	Client client.Client
}

func (k *K8sClient) GetOpenGaussCluster(namespacedName types.NamespacedName) (*gsv1.OpenGaussCluster, error) {

	gs := &gsv1.OpenGaussCluster{}

	err := k.Client.Get(context.TODO(), namespacedName, gs)

	return gs, err
}

func (k *K8sClient) GetPvList(labels map[string]string) (error, []*v1.PersistentVolume) {
	pvList := &v1.PersistentVolumeList{}
	listOpts := []client.ListOption{
		client.MatchingLabels(labels),
	}
	if err := k.Client.List(context.TODO(), pvList, listOpts...); err != nil {
		return err, nil
	}

	var pvs []*v1.PersistentVolume
	pvItems := pvList.Items
	for i := range pvItems {
		pvs = append(pvs, &pvItems[i])
	}

	return nil, pvs
}

func (k *K8sClient) GetConfigMap(configMapName string, namespace string) (error, *v1.ConfigMap) {

	configMap := &v1.ConfigMap{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      configMapName,
	}

	if err := k.Client.Get(context.TODO(), objectKey, configMap); err != nil {
		return err, nil
	}

	return nil, configMap
}

func (k *K8sClient) GetPvcList(namespace string, labels map[string]string) (error, []*v1.PersistentVolumeClaim) {
	pvcList := &v1.PersistentVolumeClaimList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.Client.List(context.TODO(), pvcList, listOpts...); err != nil {
		return err, nil
	}

	var pvcArray []*v1.PersistentVolumeClaim
	pvcItems := pvcList.Items
	for i := range pvcItems {
		pvcArray = append(pvcArray, &pvcItems[i])
	}

	return nil, pvcArray
}

func (k *K8sClient) Create(obj client.Object) error {

	if err := k.Client.Create(context.TODO(), obj); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) GetServiceList(namespace string, labels map[string]string) (error, []*v1.Service) {
	serviceList := &v1.ServiceList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.Client.List(context.TODO(), serviceList, listOpts...); err != nil {
		return err, nil
	}

	var serviceArray []*v1.Service
	serviceItems := serviceList.Items
	for i := range serviceItems {
		serviceArray = append(serviceArray, &serviceItems[i])
	}

	return nil, serviceArray
}

func (k *K8sClient) GetPodList(namespace string, labels map[string]string) (error, []*v1.Pod) {
	podList := &v1.PodList{}
	listOpts := []client.ListOption{
		client.InNamespace(namespace),
		client.MatchingLabels(labels),
	}
	if err := k.Client.List(context.TODO(), podList, listOpts...); err != nil {
		return err, nil
	}

	var podArray []*v1.Pod
	podItems := podList.Items
	for i := range podItems {
		podArray = append(podArray, &podItems[i])
	}

	return nil, podArray
}

func (k *K8sClient) GetPod(namespace string, name string) (error, *v1.Pod) {

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      name,
	}

	pod := &v1.Pod{}
	if err := k.Client.Get(context.TODO(), objectKey, pod); err != nil {
		return err, pod
	}

	return nil, pod
}

func (k *K8sClient) GetPv(pvName string, namespace string) (*v1.PersistentVolume, error) {

	pv := &v1.PersistentVolume{}

	objectKey := client.ObjectKey{
		Namespace: namespace,
		Name:      pvName,
	}

	if err := k.Client.Get(context.TODO(), objectKey, pv); err != nil {
		return nil, err
	}

	return pv, nil
}

func (k *K8sClient) PatchPv(modifyPv *v1.PersistentVolume, pv *v1.PersistentVolume) error {

	patch := client.MergeFrom(pv.DeepCopyObject().(client.Object))

	if err := k.Client.Patch(context.TODO(), modifyPv, patch); err != nil {
		return err
	}

	return nil
}

func (k *K8sClient) UpdateOpenGaussCluster(modifyGs *gsv1.OpenGaussCluster) error {

	if err := k.Client.Status().Update(context.TODO(), modifyGs); err != nil {
		return err
	}

	return nil
}
