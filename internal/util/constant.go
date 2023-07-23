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

// gauss db command
const (
	DbCommandStr1 = "bash"
	DbCommandStr2 = "-c"
	DbCommandStr3 = "> echo -e \"omm soft nofile 640000\\n omm hard nofile 640000\" >> /etc/security/limits.d/nofile.conf;\n" +
		"echo -e \"root soft nofile 640000\\n root hard nofile 640000\" >> /etc/security/limits.d/nofile.conf;\n" +
		"ulimit -n 640000;\n" +
		"bash /entrypoint.sh; "
)

var GaussDbCommand = []string{DbCommandStr1, DbCommandStr2, DbCommandStr3}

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
	ExporterUsername       = "zhengxin"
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
)

// init 创建账号密码、权限授权
const (
	InitCommandStr1 = "/bin/sh"
	InitCommandStr2 = "-c"
	InitCommandStr3 = "su - omm -c \"" +
		"gs_guc reload -N all -I all -h 'host all all 0.0.0.0/0 sha256';" +
		"gs_guc reload -N all -I all -h 'host replication all 0.0.0.0/0 sha256';" +
		"gsql -d postgres -p 5432 -c \\\"   create user rep1 with sysadmin replication identified by 'asdfg.1314';   \\\";" +
		"\""
)

var GetInitCommand = []string{InitCommandStr1, InitCommandStr2, InitCommandStr3}

// clusterState
const (
	RUNNING = "Running"
)

// switchover
const (
	SwitchoverCommandStr1    = "/bin/sh"
	SwitchoverCommandStr2    = "-c"
	CommandSwitchover        = "su - omm -c 'gs_ctl switchover -D /opengauss/cluster/datanode/dn1'"
	CommandGetPrimaryPodName = "su - omm -c \"cm_ctl query -Cv|grep '|' |tr '|' '\\n' |grep 'Primary'\"|awk '{print $2}'"
	NeedSwitch               = "needSwitch"
	Switching                = "switching"
	Complete                 = "complete"
)

var SwitchoverCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandSwitchover}
var GetPrimaryPodNameCommand = []string{SwitchoverCommandStr1, SwitchoverCommandStr2, CommandGetPrimaryPodName}

// standby reconstruct
const (
	SrStageCreate  = "create"
	SrStageRunning = "running"
	SrStageSucceed = "succeed"
	SrStageFailed  = "failed"
)
