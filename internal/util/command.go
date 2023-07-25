package util

const (
	commandStr1 = "/bin/sh"
	commandStr2 = "-c"
)

// gauss db command
const (
	dbCommand = "> echo -e \"omm soft nofile 640000\\n omm hard nofile 640000\" >> /etc/security/limits.d/nofile.conf;\n" +
		"echo -e \"root soft nofile 640000\\n root hard nofile 640000\" >> /etc/security/limits.d/nofile.conf;\n" +
		"ulimit -n 640000;\n" +
		"bash /entrypoint.sh; "
)

var GaussDbCommand = []string{commandStr1, commandStr2, dbCommand}

// init 创建账号密码、权限授权
const initCommand = "su - omm -c \"" +
	"gs_guc reload -N all -I all -h 'host all all 0.0.0.0/0 sha256';" +
	"gs_guc reload -N all -I all -h 'host replication all 0.0.0.0/0 sha256';" +
	"gsql -d postgres -p 5432 -c \\\"   create user rep1 with sysadmin replication identified by 'sdfg.1314';   \\\";" +
	"\""

var GetInitCommand = []string{commandStr1, commandStr2, initCommand}

// 创建 防止健康探针的目录 /prohibition
const mkdirProhibition = "mkdir /prohibition"

var CommandMkdirProhibition = []string{commandStr1, commandStr2, mkdirProhibition}

// 删除 防止健康探针的目录 /prohibition
const rmProhibition = "rm -rf /prohibition"

var CommandRmProhibition = []string{commandStr1, commandStr2, rmProhibition}

// 停止数据节点，不会被cma拉起
const stopDn = "su - omm -c 'cm_ctl stop -n ${1} -D /opengauss/cluster/datanode/dn1' "

var CommandStopDn = []string{commandStr1, commandStr2, stopDn}

// 获取数据节点NodeId
const getDataNodeId = "su - omm -c \" " +
	"    cm_ctl query -Cv | grep '|' |tr '|' '\\n' | grep '${1}'  " +
	"\" | awk '{print$1}' "

var CommandGetDataNodeId = []string{commandStr1, commandStr2, getDataNodeId}

// 启动数据节点
const startDn = "su - omm -c 'cm_ctl start -n ${1} -D /opengauss/cluster/datanode/dn1' "

var CommandStartDn = []string{commandStr1, commandStr2, startDn}

// 获取实例状态
const getInstanceStatus = "su - omm -c \" " +
	"    cm_ctl query -Cv | grep '|' |tr '|' '\\n' | grep '${1}'  " +
	"\" | awk '{print$6}' "

var CommandGetInstanceStatus = []string{commandStr1, commandStr2, getInstanceStatus}

// 备机重建
const standbyReconstruct = "su - omm -c 'cm_ctl build -n ${1} -D /opengauss/cluster/datanode/dn1' "

var CommandStandbyReconstruct = []string{commandStr1, commandStr2, standbyReconstruct}
