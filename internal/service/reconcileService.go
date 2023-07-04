package service

import (
	"fmt"
	"io/ioutil"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/klog/v2"
	gsv1 "openGauss-operator/api/v1"
	nativeClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"strconv"
)

type RcSvc struct {
	K8sClient nativeClient.K8sClient
}

func (r *RcSvc) FixedNode(gs *gsv1.OpenGaussCluster, pod *v1.Pod) error {

	ord, err := GetPodOrdinal(pod)
	if err != nil {
		return err
	}

	pvName := getPvName(gs.Name, ord)
	pv, err := r.K8sClient.GetPv(pvName, gs.Namespace)
	if err != nil {
		return err
	}
	if pv.Spec.NodeAffinity != nil {
		return nil
	}

	nodeName := pod.Spec.NodeName
	modifiedPv := pv.DeepCopy()
	modifiedPv.Spec.NodeAffinity = setVolumeNodeAffinity(nodeName)

	if err := r.K8sClient.PatchPv(modifiedPv, pv); err != nil {
		return err
	}

	return nil
}

func NewVersionedDbPod(gs *gsv1.OpenGaussCluster, ordinal int) *v1.Pod {

	// 更新版本
	//  (待补充)

	// 填充pod
	dbPod := getDbPodFromTemplate(gs, ordinal)

	setDbVolume(gs, dbPod, ordinal)

	return dbPod
}

func getExporterPodFromTemplate(gs *gsv1.OpenGaussCluster) *v1.Pod {

	var exporterPod = &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            GetExporterPodName(gs.Name),
			Namespace:       gs.Namespace,
			Labels:          setExporterPodLabels(gs, util.PodTypeExporter),
			Annotations:     getExporterPodsAnnotationSet(gs),
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name:      util.ContainerNameGaussExporter,
					Image:     gs.Spec.Images.GaussExporter,
					Env:       setGaussExporterEnv(gs),
					Resources: getContainerResources(&gs.Spec.DBResources),
					Ports: []v1.ContainerPort{
						{
							ContainerPort: util.ContainerPortExporter,
						},
					},
				},
			},
		},
	}
	return exporterPod
}

func getCmsPodFromTemplate(gs *gsv1.OpenGaussCluster, ordinal int) *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getCmsPodName(gs.Name, ordinal),
			Namespace:       gs.Namespace,
			Labels:          setCmsPodLabels(gs, util.PodTypeCMS, ordinal),
			Annotations:     setDbAndCmsPodAnnotation(gs, util.PodTypeCMS, ordinal),
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name:         util.ContainerNameGaussCms,
					Image:        gs.Spec.Images.GaussDB,
					Command:      util.GaussDbCommand,
					Env:          setGaussCmsEnv(),
					Resources:    getContainerResources(&gs.Spec.DBResources),
					VolumeMounts: setGaussCmsVolumeMounts(),
				},
			},
			Affinity:  setPodAntiAffinity(util.PodTypeKey, util.PodTypeCMS, gs.Name),
			Hostname:  getCmsPodName(gs.Name, ordinal),
			Subdomain: getCmsSvcName(gs.Name, ordinal),
		},
	}
}

func NewVersionedExporterPod(gs *gsv1.OpenGaussCluster) *v1.Pod {

	// 更新版本
	//  (待补充)

	// 填充pod
	cmsPod := getExporterPodFromTemplate(gs)

	return cmsPod
}

func NewClusterXmlConfigMap(gs *gsv1.OpenGaussCluster) (error, *v1.ConfigMap) {
	err, data := getClusterXml(gs)
	if err != nil {
		return err, nil
	}

	return nil, &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            GetClusterXmlConfigMapName(gs.Name),
			Namespace:       gs.Namespace,
			Labels:          gs.Labels,
			Annotations:     gs.Annotations,
			OwnerReferences: makeOwnerRef(gs),
		},
		Data: data,
	}
}

func getClusterXml(gs *gsv1.OpenGaussCluster) (error, map[string]string) {

	data := map[string]string{}
	var err error
	architecture := gs.Spec.Architecture

	if util.ArchitectureSplit == architecture {
		fileName := "customConfig\\configmap\\cluster_split_" + strconv.Itoa(int(*gs.Spec.DataNodeNum)) + ".xml"
		err, data[util.SubPathClusterXml] = readFile(fileName)
		return err, data
	} else {
		err = fmt.Errorf("ClusterXml cannot be used with %s type", architecture)
	}
	return err, data
}

func readFile(fileName string) (error, string) {
	context, err := ioutil.ReadFile(fileName)
	if err != nil {
		fmt.Println("Text.txt文件出错", err)
		klog.Errorf("Read %s err", fileName)
		return err, ""
	}
	return nil, string(context)
}

func NewVersionedCmsPod(gs *gsv1.OpenGaussCluster, ordinal int) *v1.Pod {

	// 更新版本
	//  (待补充)

	// 填充pod
	cmsPod := getCmsPodFromTemplate(gs, ordinal)

	setCmsVolume(gs, cmsPod)
	return cmsPod
}

func setDbVolume(gs *gsv1.OpenGaussCluster, dbPod *v1.Pod, ordinal int) {
	dbPod.Spec.Volumes = []v1.Volume{
		*setVolumeClusterXml(gs.Name),
		*setVolumeGaussData(gs.Name, ordinal),
	}
}

func setCmsVolume(gs *gsv1.OpenGaussCluster, cmsPod *v1.Pod) {
	cmsPod.Spec.Volumes = []v1.Volume{
		*setVolumeClusterXml(gs.Name),
	}
}

func setVolumeClusterXml(gsName string) *v1.Volume {
	return &v1.Volume{
		Name: util.VolumeClusterXml,
		VolumeSource: v1.VolumeSource{
			ConfigMap: &v1.ConfigMapVolumeSource{
				LocalObjectReference: v1.LocalObjectReference{
					Name: GetClusterXmlConfigMapName(gsName),
				},
			},
		},
	}
}

func setVolumeGaussData(gsName string, ordinal int) *v1.Volume {
	return &v1.Volume{
		Name: util.VolumeGaussData,
		VolumeSource: v1.VolumeSource{
			PersistentVolumeClaim: &v1.PersistentVolumeClaimVolumeSource{
				ClaimName: getPvcName(gsName, ordinal),
			},
		},
	}
}

func IsCreated(pod *v1.Pod) bool {
	return pod.Status.Phase != ""
}

func IsRunningAndReady(pod *v1.Pod) bool {
	return pod.Status.Phase == v1.PodRunning && isPodReady(pod)
}

func isPodReady(pod *v1.Pod) bool {
	status := pod.Status
	_, condition := getPodCondition(&status, v1.PodReady)
	return condition != nil && condition.Status == v1.ConditionTrue
}

func getPodCondition(status *v1.PodStatus, conditionType v1.PodConditionType) (int, *v1.PodCondition) {
	if status == nil {
		return -1, nil
	}
	conditions := status.Conditions
	if conditions == nil {
		return -1, nil
	}
	for i := range conditions {
		if conditions[i].Type == conditionType {
			return i, &conditions[i]
		}
	}
	return -1, nil
}

func getDbPodFromTemplate(gs *gsv1.OpenGaussCluster, ordinal int) *v1.Pod {

	dbPod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getDbPodName(gs.Name, ordinal),
			Namespace:       gs.Namespace,
			Labels:          setDbPodLabels(gs, util.PodTypeDB, ordinal),
			Annotations:     setDbAndCmsPodAnnotation(gs, util.PodTypeDB, ordinal),
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name:         util.ContainerNameGaussDb,
					Image:        gs.Spec.Images.GaussDB,
					Command:      util.GaussDbCommand,
					Env:          setGaussDbEnv(),
					Resources:    getContainerResources(&gs.Spec.DBResources),
					VolumeMounts: setGaussDbVolumeMounts(),
					Ports: []v1.ContainerPort{
						{
							ContainerPort: 5432,
							Protocol:      "TCP",
						},
					},
				},
			},
			Affinity:  setPodAntiAffinity(util.PodTypeKey, util.PodTypeDB, gs.Name),
			Hostname:  getDbPodName(gs.Name, ordinal),
			Subdomain: getDbSvcName(gs.Name, ordinal),
		},
	}
	return dbPod
}

func setGaussCmsVolumeMounts() []v1.VolumeMount {
	return []v1.VolumeMount{
		mountVolumeClusterXml(),
	}
}

func setGaussDbVolumeMounts() []v1.VolumeMount {
	return []v1.VolumeMount{
		mountVolumeClusterXml(),
		mountVolumeGaussData(),
	}
}

func mountVolumeGaussData() v1.VolumeMount {
	return v1.VolumeMount{
		Name:      util.VolumeGaussData,
		MountPath: util.MountPatGaussData,
	}
}

func mountVolumeClusterXml() v1.VolumeMount {
	return v1.VolumeMount{
		Name:      util.VolumeClusterXml,
		MountPath: util.MountPathClusterXml,
		SubPath:   util.SubPathClusterXml,
	}
}

func setGaussExporterEnv(gs *gsv1.OpenGaussCluster) []v1.EnvVar {
	return []v1.EnvVar{
		{
			Name:  util.ExporterDataSourceName,
			Value: getExporterDataSourceUrl(gs),
		},
	}
}

func getExporterDataSourceUrl(gs *gsv1.OpenGaussCluster) string {
	var url string
	dataNodeNum := int(*gs.Spec.DataNodeNum)
	for i := 0; i < dataNodeNum; i++ {
		url += getOneDataSourceUrl(gs, i)
		if i+1 != dataNodeNum {
			url += ","
		}
	}
	return url
}

func getOneDataSourceUrl(gs *gsv1.OpenGaussCluster, i int) string {
	return "postgresql://" + util.ExporterUsername + ":" + util.ExporterPassword +
		"@" + getDbPodName(gs.Name, i) + "." + getDbSvcName(gs.Name, i) + ":5432/postgres?sslmode=disable"
}

func setGaussCmsEnv() []v1.EnvVar {
	envs := setGaussDbEnv()
	env := v1.EnvVar{
		Name:  "IS_CMS",
		Value: "true",
	}
	envs = append(envs, env)
	return envs
}

func setGaussDbEnv() []v1.EnvVar {
	return []v1.EnvVar{
		{
			Name:  "GS_PASSWORD",
			Value: util.GsPassword,
		},
	}
}

func getContainerResources(resources *gsv1.ResourceList) v1.ResourceRequirements {
	return v1.ResourceRequirements{
		Limits: v1.ResourceList{
			"cpu":    resources.Limits["cpu"],
			"memory": resources.Limits["memory"],
		},
		Requests: v1.ResourceList{
			"cpu":    resources.Requests["cpu"],
			"memory": resources.Requests["memory"],
		},
	}
}

func setPodAntiAffinity(key string, value string, ogcName string) *v1.Affinity {
	return &v1.Affinity{
		PodAntiAffinity: &v1.PodAntiAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []v1.PodAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key: util.OgcNameKey,
								Values: []string{
									ogcName,
								},
								Operator: "In",
							},
							{
								Key: key,
								Values: []string{
									value,
								},
								Operator: "In",
							},
						},
					},
					TopologyKey: util.HostnameKey,
				},
			},
		},
	}
}

func makeOwnerRef(gs *gsv1.OpenGaussCluster) []metav1.OwnerReference {
	return []metav1.OwnerReference{
		{
			APIVersion: gs.TypeMeta.APIVersion,
			Kind:       gs.TypeMeta.Kind,
			Name:       gs.ObjectMeta.Name,
			UID:        gs.ObjectMeta.UID,
		},
	}
}

func getExporterPodsAnnotationSet(gs *gsv1.OpenGaussCluster) labels.Set {
	desiredAnnotations := getBasePodAnnotationSet(gs)
	desiredAnnotations["gyt.io/scrape_port"] = string(util.ContainerPortExporter)
	desiredAnnotations["gyt.io/should_be_scraped"] = "true"
	return desiredAnnotations
}

func setDbAndCmsPodAnnotation(gs *gsv1.OpenGaussCluster, podType string, ordinal int) labels.Set {
	annotations := getBasePodAnnotationSet(gs)
	if fixedIp := findFixedPodIp(gs, podType, ordinal); fixedIp != "" {
		annotations[util.CalicoFixedIpKey] = "[\"" + fixedIp + "\"]"
	}
	return annotations
}

func getBasePodAnnotationSet(gs *gsv1.OpenGaussCluster) labels.Set {
	podAnnotations := gs.Annotations
	if podAnnotations == nil {
		podAnnotations = map[string]string{}
	}
	return podAnnotations
}

func GetClusterXmlConfigMapName(gsName string) string {
	return fmt.Sprintf("%s-cluster-xml", gsName)
}

func getPvcName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-pvc", getDbPodName(gsName, ordinal))
}

func getPvName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-pv", getDbPodName(gsName, ordinal))
}

func getDbSvcName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-svc", getDbPodName(gsName, ordinal))
}

func getCmsSvcName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-svc", getCmsPodName(gsName, ordinal))
}

func getDbPodName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-%d", gsName, ordinal)
}

func getCmsPodName(gsName string, ordinal int) string {
	return fmt.Sprintf("%s-cms-%d", gsName, ordinal)
}

func GetExporterPodName(gsName string) string {
	return fmt.Sprintf("%s-exporter", gsName)
}

func GetPodOrdinal(pod *v1.Pod) (int, error) {
	ordinal, err := strconv.Atoi(pod.Name[(len(pod.Name) - 1):])
	if err != nil {
		return ordinal, err
	}
	return ordinal, nil
}

func GetPvcOrdinal(pvName string) (int, error) {
	ordinal, err := strconv.Atoi(pvName[(len(pvName) - 5):(len(pvName) - 4)])
	if err != nil {
		return ordinal, err
	}
	return ordinal, nil
}

func GetPvOrdinal(pvName string) (int, error) {
	ordinal, err := strconv.Atoi(pvName[(len(pvName) - 4):(len(pvName) - 3)])
	if err != nil {
		return ordinal, err
	}
	return ordinal, nil
}

func GetSvcOrdinal(service *v1.Service) (int, error) {
	ordinal, err := strconv.Atoi(service.Name[(len(service.Name) - 5):(len(service.Name) - 4)])
	if err != nil {
		return ordinal, err
	}
	return ordinal, nil
}

func getPodNameWithSvc(gsName string, podType string, ord int) string {
	if podType == util.PodTypeDB {
		return getDbPodName(gsName, ord)
	} else if podType == util.PodTypeCMS {
		return getCmsPodName(gsName, ord)
	}
	return ""
}

func SetPvAndPvcLabels(gs *gsv1.OpenGaussCluster) map[string]string {
	pvLabels := setBaseLabels(gs)
	pvLabels[util.StorageTypeKey] = gs.Spec.DBStorage.StorageType
	return pvLabels
}

func setPvAndPvcAnnotations(gs *gsv1.OpenGaussCluster) map[string]string {
	pvAnnotations := setBaseAnnotations(gs)
	return pvAnnotations
}

func setBaseLabels(gs *gsv1.OpenGaussCluster) map[string]string {
	gsCopy := gs.DeepCopy()
	baseLabels := gsCopy.Labels
	baseLabels[util.BaseNameKey] = util.BaseNameValue
	baseLabels[util.OgcNameKey] = gs.Name
	return baseLabels
}

func setBaseAnnotations(gs *gsv1.OpenGaussCluster) map[string]string {
	gsCopy := gs.DeepCopy()
	baseAnnotations := gsCopy.Annotations
	return baseAnnotations
}

func setServicesLabels(gs *gsv1.OpenGaussCluster, podType string, ord int) map[string]string {
	svcLabels := SetServicesLabelsByType(gs, podType)
	svcLabels[util.PodNameKey] = getPodNameWithSvc(gs.Name, podType, ord)
	return svcLabels
}

func SetServicesLabelsByType(gs *gsv1.OpenGaussCluster, podType string) map[string]string {
	svcLabels := setBaseLabels(gs)
	svcLabels[util.PodTypeKey] = podType
	return svcLabels
}

func setDbPodLabels(gs *gsv1.OpenGaussCluster, podType string, ordinal int) map[string]string {
	podLabels := SetPodsLabelsByType(gs, podType)
	podLabels[util.PodNameKey] = getDbPodName(gs.Name, ordinal)
	return podLabels
}

func setCmsPodLabels(gs *gsv1.OpenGaussCluster, podType string, ordinal int) map[string]string {
	podLabels := SetPodsLabelsByType(gs, podType)
	podLabels[util.PodNameKey] = getCmsPodName(gs.Name, ordinal)
	return podLabels
}

func setExporterPodLabels(gs *gsv1.OpenGaussCluster, podType string) map[string]string {
	podLabels := SetPodsLabelsByType(gs, podType)
	podLabels[util.PodNameKey] = GetExporterPodName(gs.Name)
	return podLabels
}

func SetPodsLabelsByType(gs *gsv1.OpenGaussCluster, podType string) map[string]string {
	podBaseLabels := setBaseLabels(gs)
	podBaseLabels[util.PodTypeKey] = podType
	return podBaseLabels
}

func NewCmsService(gs *gsv1.OpenGaussCluster, ord int) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getCmsSvcName(gs.Name, ord),
			Namespace:       gs.Namespace,
			Labels:          setServicesLabels(gs, util.PodTypeCMS, ord),
			Annotations:     gs.Annotations,
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.ServiceSpec{
			Selector: setServicesLabels(gs, util.PodTypeCMS, ord),
			Ports: []v1.ServicePort{
				{
					Port: 80,
				},
			},
		},
	}
}

func PersistentVolumeClaim(gs *gsv1.OpenGaussCluster, ord int) *v1.PersistentVolumeClaim {
	return &v1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getPvcName(gs.Name, ord),
			Labels:          SetPvAndPvcLabels(gs),
			Namespace:       gs.Namespace,
			Annotations:     setPvAndPvcAnnotations(gs),
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.PersistentVolumeClaimSpec{
			AccessModes: []v1.PersistentVolumeAccessMode{
				"ReadWriteOnce",
			},
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{
					"storage": gs.Spec.DBStorage.DiskCapacity,
				},
			},
			VolumeName:       getPvName(gs.Name, ord),
			StorageClassName: &gs.Spec.DBStorage.StorageClassName,
		},
	}
}

func NewPersistentVolume(gs *gsv1.OpenGaussCluster, ord int) *v1.PersistentVolume {
	return &v1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getPvName(gs.Name, ord),
			Labels:          SetPvAndPvcLabels(gs),
			Annotations:     setPvAndPvcAnnotations(gs),
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.PersistentVolumeSpec{
			Capacity: v1.ResourceList{
				"storage": gs.Spec.DBStorage.DiskCapacity,
			},
			PersistentVolumeSource: setPersistentVolumeSource(gs),
			AccessModes: []v1.PersistentVolumeAccessMode{
				"ReadWriteOnce",
			},
			StorageClassName: gs.Spec.DBStorage.StorageClassName,
		},
	}
}

func setPersistentVolumeSource(gs *gsv1.OpenGaussCluster) v1.PersistentVolumeSource {
	storageType := gs.Spec.DBStorage.StorageType
	persistentVolumeSource := v1.PersistentVolumeSource{}

	if storageType == util.StorageTypeLocal {
		persistentVolumeSource.HostPath = &v1.HostPathVolumeSource{
			Path: util.HostPathPrefix + gs.Name,
		}
	}
	// else share

	return persistentVolumeSource

}

func NewDbService(gs *gsv1.OpenGaussCluster, ord int) *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getDbSvcName(gs.Name, ord),
			Namespace:       gs.Namespace,
			Labels:          setServicesLabels(gs, util.PodTypeDB, ord),
			Annotations:     gs.Annotations,
			OwnerReferences: makeOwnerRef(gs),
		},
		Spec: v1.ServiceSpec{
			Ports:    setPorts(gs, ord),
			Selector: setServicesLabels(gs, util.PodTypeDB, ord),
			Type:     setServiceSpecType(gs.Spec.NetworkType),
		},
	}
}

func setPorts(gs *gsv1.OpenGaussCluster, ord int) []v1.ServicePort {

	return []v1.ServicePort{
		{
			Protocol: "TCP",
			Port:     5432,
			TargetPort: intstr.IntOrString{
				IntVal: 5432,
			},
			NodePort: setNodePort(gs, ord),
		},
	}
}

func setNodePort(gs *gsv1.OpenGaussCluster, ord int) int32 {
	networkType := gs.Spec.NetworkType
	if util.NetworkTypeNodePort == networkType {
		return *gs.Spec.Ports + int32(ord)
	}
	return 0
}

func setServiceSpecType(networkType string) v1.ServiceType {
	if util.NetworkTypeNodePort == networkType {
		return "NodePort"
	}
	return ""
}

func setVolumeNodeAffinity(nodeName string) *v1.VolumeNodeAffinity {
	return &v1.VolumeNodeAffinity{
		Required: &v1.NodeSelector{
			NodeSelectorTerms: []v1.NodeSelectorTerm{
				{
					MatchExpressions: []v1.NodeSelectorRequirement{
						{
							Key: util.HostnameKey,
							Values: []string{
								nodeName,
							},
							Operator: "In",
						},
					},
				},
			},
		},
	}
}

func findFixedPodIp(gs *gsv1.OpenGaussCluster, podType string, ordinal int) string {

	if util.NetworkTypeNodePort != gs.Spec.NetworkType {
		return ""
	}

	var conditions []gsv1.OpenGaussPodCondition

	if util.PodTypeDB == podType {
		conditions = gs.Status.Conditions
	} else if util.PodTypeCMS == podType {
		conditions = gs.Status.CmsConditions
	} else {
		conditions = []gsv1.OpenGaussPodCondition{}
	}

	for i := 0; i < len(conditions); i++ {
		if i == ordinal {
			return conditions[i].Ip
		}
	}
	return ""
}

func fixedPodIp(gs *gsv1.OpenGaussCluster, gsStatus *gsv1.OpenGaussClusterStatus) {

	if util.NetworkTypeNodePort != gs.Spec.NetworkType {
		return
	}

	oldConditions := gs.Status.Conditions
	newConditions := gsStatus.Conditions
	oldSize := len(oldConditions)
	newSize := len(newConditions)
	smallSize := oldSize
	if smallSize > newSize {
		smallSize = newSize
	}

	for i := 0; i < smallSize; i++ {
		if newConditions[i].Ip == "" {
			newConditions[i].Ip = oldConditions[i].Ip
		}
		if newConditions[i].Ip != oldConditions[i].Ip {
			gsStatus.State = "Error"
			gsStatus.Message = fmt.Sprintf("%s pod Ip conflict, old pod Ip is %s, "+
				"new pod is %s", newConditions[i].Name, oldConditions[i].Ip, newConditions[i].Ip)
		}
	}
}

func MakePodCondition(pod *v1.Pod) *gsv1.OpenGaussPodCondition {
	return &gsv1.OpenGaussPodCondition{
		Name:     pod.Name,
		Ip:       pod.Status.PodIP,
		NodeName: pod.Spec.NodeName,
		NodeIp:   pod.Status.HostIP,
		Phase:    pod.Status.Phase,
		Message:  pod.Status.Message,
	}
}

func (r *RcSvc) UpdateOpenGaussClusterStatus(gs *gsv1.OpenGaussCluster, gsStatus *gsv1.OpenGaussClusterStatus) error {

	if gsStatus.CurrentReplicas == *gs.Spec.DataNodeNum {
		gsStatus.State = "Running"
	} else {
		gsStatus.State = "Error"
	}
	gsStatus.Replicas = gs.Spec.DataNodeNum

	fixedPodIp(gs, gsStatus)

	// 判断数据是否有变动
	if isConsistentStatus(gs, gsStatus) {
		return nil
	}
	gs.Status = *gsStatus
	if err := r.K8sClient.UpdateOpenGaussCluster(gs); err != nil {
		return err
	}

	return nil
}

func isConsistentStatus(gs *gsv1.OpenGaussCluster, gsStatus *gsv1.OpenGaussClusterStatus) bool {
	return gs.Status.State == gsStatus.State &&
		gs.Status.Replicas == gsStatus.Replicas &&
		gs.Status.CurrentReplicas == gsStatus.CurrentReplicas &&
		len(gs.Status.Conditions) == len(gsStatus.Conditions)
}
