package util

// 集群部署架构，OpenGaussClusterSpec.Type的值
const (
	// 拆分，cms和db分开部署在不同的Pod
	ArchitectureSplit = "split"
	// 共同，cm和db在一个Pod
	ArchitectureMerge = "merge"
)

// 网络架构
const (
	NetworkTypeNodePort = "overlayNodePort"
)

// storage
const (
	StorageTypeLocal = "local"
	StorageTypeShare = "share"
	StorageTypeMix   = "mix"
	HostPathPrefix   = "/data/cmdb/"
)

// label/annotation
const (
	BaseNameKey      = "cmdb.cmos.cn/base"
	BaseNameValue    = "cmdb"
	OgcNameKey       = "cmdb.cmos.cn/ogcName"
	PodNameKey       = "cmdb.cmos.cn/podName"
	PodTypeKey       = "cmdb.cmos.cn/podType"
	StorageTypeKey   = "cmdb.cmos.cn/storageType"
	CalicoFixedIpKey = "cni.projectcalico.org/ipAddrs"
	HostnameKey      = "kubernetes.io/hostname"
	OperatorIn       = "In"
)

// pod type
const (
	PodTypeDB       = "gauss-db"
	PodTypeCMS      = "split-cms"
	PodTypeExporter = "gauss-exporter"
)

// container
const (
	ContainerNameGaussDb       = "gauss-db"
	ContainerNameGaussCms      = "split-cms"
	ContainerNameGaussExporter = "gauss-exporter"
	VolumeClusterXml           = "cluster-xml"
	MountPathClusterXml        = "/opt/conf/cluster.xml"
	SubPathClusterXml          = "cluster.xml"
	VolumeGaussData            = "gauss-data"
	MountPatGaussData          = "/opengauss/cluster"
)

const (
	GsPassword                 = "test@123"
	CmsPodNum                  = 3
	OpenGaussClusterKind       = "OpenGaussCluster"
	OpenGaussClusterBrKind     = "OpenGaussBackupRecovery"
	OpenGaussClusterApiVersion = "gaussdb.gaussdb.middleware.cmos.cn/v1"
)

// gauss exporter
const (
	ContainerPortExporter  = 9187
	ExporterDataSourceName = "DATA_SOURCE_NAME"
	ExporterUsername       = "monitor"
	ExporterPassword       = "Test_123"
)

// backup recovery
const (
	BrStageStop                 = ""
	BrStageCreate               = "create"
	BrStageRunning              = "running"
	BrStageSucceed              = "succeed"
	BrStageFailed               = "failed"
	MountPathBrData             = "/backup/gauss"
	CronBackupContainerName     = "cron-backup"
	ManualBackupContainerName   = "manual-backup"
	ManualRecoveryContainerName = "manual-recovery"
	TempBackupPodSuffix         = "-0"
	BackupRequestCpu            = "1"
	BackupRequestMem            = "1Gi"
	BackupLimitCpu              = "4"
	BackupLimitMem              = "8Gi"
	RecoveryRequestCpu          = "1"
	RecoveryRequestMem          = "1Gi"
	RecoveryLimitCpu            = "4"
	RecoveryLimitMem            = "8Gi"
	EnvNameAddress              = "address"
	EnvNameMode                 = "mode"
	EnvNameBackupFile           = "backupFile"
	BackupRestartPolicyNever    = "Never"
	EnvNameBrUsername           = "BrUsername"
	EnvNameBrPassword           = "BrPassword"
	BrUsername                  = "rep1"
	BrPassword                  = "sdfg.1314"
	EnvNameTransferUsername     = "TransferUsername"
	EnvNameTransferPassword     = "TransferPassword"
	TransferUsername            = "root"
	TransferPassword            = "test#123"
	EnvNameInstanceIp           = "instanceIp"
	BackoffLimit                = 3
	PodLogTailLine              = 20
	BackupSucceedLogSign        = "completed"
	JobPodCompletedStatus       = "Succeeded"
)

// clusterState
const (
	RUNNING = "Running"
)

// delete data
const (
	FinalizerName        = "opengauss.finalizers.io"
	LabelOwnerCluster    = "OwnerCluster"
	LabelJobName         = "job-name"
	LabelMiddlewareKey   = "middleware"
	LabelMiddlewareValue = "opengauss"
)

// switchover
const (
	Failed   = "failed"
	Complete = "complete"
)

// command
const (
	SwitchoverCommandStr1    = "/bin/sh"
	SwitchoverCommandStr2    = "-c"
	CommandSwitchover        = "su - omm -c 'gs_ctl switchover -D /opengauss/cluster/datanode/dn1'"
	CommandGetPrimaryPodName = "su - omm -c \"cm_ctl query -Cv|grep '|' |tr '|' '\\n' |grep 'Primary'\"|awk '{print $2}'"
	CommandGetClusterState   = "su - omm -c \"cm_ctl query -Cv|grep 'cluster_state'\"|awk '{print $3}'"
	CommandGetPodsState      = "su - omm -c \"cm_ctl query -Cv|sed -n '20p'|tr '|' '\\n'\"|awk '{print $2,$6}'"
)

var SwitchoverCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandSwitchover}
var GetPrimaryPodNameCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandGetPrimaryPodName}
var GetClusterStateCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandGetClusterState}
var GetPodsStateCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandGetPodsState}

// standby reconstruct
const (
	SrStageCreate            = "create"
	SrStageRunning           = "running"
	SrStageSucceed           = "succeed"
	SrStageFailed            = "failed"
	SrAnnotationStartTimeKey = "StandbyReconstructStartTime"
	TimeFormat               = "2006-01-02 15:04:05"
)

// Datanode State
const (
	DnStateNormal = "Normal"
)

// instance migration
const (
	ImStageCreate            = "create"
	ImStageRunning           = "running"
	ImStageSucceed           = "succeed"
	ImStageFailed            = "failed"
	ImAnnotationStartTimeKey = "StandbyReconstructStartTime"
)

const (
	ClusterPhaseNone        = ""
	ClusterPhaseCreating    = "Creating"
	ClusterPhaseRunning     = "Running"
	ClusterPhaseReconciling = "Reconciling"
	ClusterPhaseUpdating    = "Updating"

	ClusterSwitch         = "switch"
	ClusterResourceChange = "resourceChange"
	ClusterInstanceChage  = "instanceChange"
	//ClusterDrainPod       = "drainPod"
)
const (
	OpenGaussRunningState = "Normal"
)
