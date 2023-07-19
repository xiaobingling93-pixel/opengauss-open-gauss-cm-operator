package service

import (
	"fmt"
	v1 "k8s.io/api/batch/v1"
	coreV1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	gsv1 "openGauss-operator/api/v1"
	customClient "openGauss-operator/internal/client"
	"openGauss-operator/internal/util"
	"reflect"
	"time"
)

type BackupRecoveryInterface interface {
	ReconcileBackupRecovery(gs *gsv1.OpenGaussCluster) error
	ReconcileBrBackupRecovery(br *gsv1.OpenGaussBackupRecovery) error
}

type BackupRecovery struct {
	K8sClient customClient.K8sClient
}

var _ BackupRecoveryInterface = &BackupRecovery{}

func NewBackupRecovery(client customClient.K8sClient) BackupRecoveryInterface {
	return &BackupRecovery{K8sClient: client}
}

func (r *BackupRecovery) ReconcileBrBackupRecovery(br *gsv1.OpenGaussBackupRecovery) error {

	// 开启|关闭 定时备份
	if err := r.ReconcileBrCronBackup(br); err != nil {
		return err
	}

	// 开启|关闭 手动备份
	if err := r.reconcileBrManualBackup(br); err != nil {
		return err
	}

	// 开启|关闭 手动恢复
	if err := r.reconcileBrManualRecovery(br); err != nil {
		return err
	}

	return nil
}

func (r *BackupRecovery) ReconcileBackupRecovery(gs *gsv1.OpenGaussCluster) error {

	// get cr br object
	namespacedName := types.NamespacedName{
		Namespace: gs.Namespace,
		Name:      gs.Name,
	}
	br, err := r.K8sClient.GetOpenGaussBackupRecovery(namespacedName)
	if err != nil {
		if errors.IsNotFound(err) {
			if isEmpty(gs.Spec.BackRecovery) {
				return nil
			}
			// create br
			newBr := r.newBackupRecoveryObject(gs)
			if err := r.K8sClient.Create(newBr); err != nil {
				return err
			}
			return nil
		}
		return err
	}

	// 定时备份
	if err := r.reconcileCronBackup(gs, br); err != nil {
		return err
	}

	// 手动备份
	if err := r.reconcileManualBackup(gs, br); err != nil {
		return err
	}

	// 手动恢复
	if err := r.reconcileManualRecovery(gs, br); err != nil {
		return err
	}

	return nil
}

func (r *BackupRecovery) reconcileManualRecovery(gs *gsv1.OpenGaussCluster, br *gsv1.OpenGaussBackupRecovery) error {
	//recoveries := gs.Spec.BackRecovery.Recoveries
	//
	//if len(recoveries) == 0 {
	//	return nil
	//}
	//
	//modifyBr := br.DeepCopy()
	//
	//// 判断是否需要update br。
	//for index, recovery := range recoveries {
	//	if recovery.Instruction == util.BrInstructionStart && recovery.Status == util.BrStageCreate {
	//		brIndex, brRecovery := getBrDataFromBr(br.Spec.Recoveries, recovery.PodName)
	//		// 正在创建备份，不需要更新
	//		if brIndex != -1 && brRecovery.Instruction == util.BrInstructionStart && brRecovery.Status == util.BrStageCreate {
	//			continue
	//		}
	//		// update br.recoveries
	//		modifyBr.Spec.Recoveries[index] = gsv1.BrData{
	//			PodName:     recovery.PodName,
	//			Instruction: recovery.Instruction,
	//			Status:      recovery.Status,
	//		}
	//	}
	//	if recovery.Instruction == util.BrInstructionStop && recovery.Status == util.BrStageCreate {
	//		brIndex, brRecovery := getBrDataFromBr(br.Spec.Recoveries, recovery.PodName)
	//		// 正在停止备份，不需要更新
	//		if brIndex != -1 && brRecovery.Instruction == util.BrInstructionStop && brRecovery.Status == util.BrStageCreate {
	//			continue
	//		}
	//		// update br.recoveries
	//		modifyBr.Spec.Recoveries[index] = gsv1.BrData{
	//			PodName:     recovery.PodName,
	//			Instruction: recovery.Instruction,
	//			Status:      recovery.Status,
	//		}
	//	}
	//}
	//
	//if !reflect.DeepEqual(modifyBr, br) {
	//	if err := r.K8sClient.UpdateOpenGaussBackupRecoveryObject(modifyBr, br); err != nil {
	//		return err
	//	}
	//}

	return nil
}

func (r *BackupRecovery) reconcileManualBackup(gs *gsv1.OpenGaussCluster, br *gsv1.OpenGaussBackupRecovery) error {
	ogcBackups := gs.Spec.BackRecovery.Backups
	nodeNum := int(*gs.Spec.DataNodeNum)

	modifyBr := br.DeepCopy()

	// 节点扩缩容适配
	if nodeNum < len(br.Spec.Backups) {
		modifyBr.Spec.Backups = br.Spec.Backups[:nodeNum]
	} else if nodeNum > len(br.Spec.Backups) {
		brLen := len(modifyBr.Spec.Backups)
		modifyBr.Spec.Backups = initBrData(gs)
		for i := 0; i < nodeNum; i++ {
			if i >= brLen {
				modifyBr.Spec.Backups[i].PodName = getDbPodName(gs.Name, i)
			} else {
				modifyBr.Spec.Backups[i] = br.Spec.Backups[i]
			}
		}
	}

	for i := 0; i < nodeNum; i++ {
		backupExist := false
		for _, ogcBackup := range ogcBackups {
			podName := string(ogcBackup)
			ordinal, err := util.GetPodOrdinal(podName)
			if err != nil {
				return err
			}
			if i == ordinal {
				backupExist = true
			}
		}
		nowStatus := modifyBr.Spec.Backups[i].Status
		if backupExist {
			// 存在备份命令，下发命令
			if nowStatus != util.BrStageStop {
				continue
			}
			modifyBr.Spec.Backups[i].Status = util.BrStageCreate
		} else {
			// 不存在备份命令，下发
			if nowStatus != util.BrStageStop {
				modifyBr.Spec.Backups[i].Status = util.BrStageStop
			}
		}
	}

	if !reflect.DeepEqual(modifyBr, br) {
		if err := r.K8sClient.UpdateOpenGaussBackupRecoveryObject(modifyBr, br); err != nil {
			return err
		}
	}

	return nil
}

func getBrDataFromBr(brData []gsv1.BrData, podName string) (int, *gsv1.BrData) {
	for index, data := range brData {
		if data.PodName == podName {
			return index, &data
		}
	}
	return -1, nil
}

func (r *BackupRecovery) newBackupRecoveryObject(gs *gsv1.OpenGaussCluster) *gsv1.OpenGaussBackupRecovery {
	//todo: 指定-0节点备份，后续建设动态调整从节点备份
	podName := gs.Name + util.TempBackupPodSuffix
	if gs.Spec.BackRecovery.CronBackupTime == "" {
		podName = ""
	}
	return &gsv1.OpenGaussBackupRecovery{
		ObjectMeta: metav1.ObjectMeta{
			Name:            gs.Name,
			Namespace:       gs.Namespace,
			Labels:          gs.Labels,
			Annotations:     gs.Annotations,
			OwnerReferences: util.MakeOwnerRef(gs),
		},
		Spec: gsv1.OpenGaussBackupRecoverySpec{
			Transfer: gsv1.Transfer{
				Address: gs.Spec.BackRecovery.Transfer.Address,
				Mode:    gs.Spec.BackRecovery.Transfer.Mode,
			},
			CronBackup: gsv1.CronBackupData{
				Time:    gs.Spec.BackRecovery.CronBackupTime,
				PodName: podName,
			},
			Backups:    initBrData(gs),
			Recoveries: initBrData(gs),
			Image:      gs.Spec.Images.GaussBackupRecovery,
		},
	}
}

func initBrData(gs *gsv1.OpenGaussCluster) []gsv1.BrData {
	data := make([]gsv1.BrData, *gs.Spec.DataNodeNum)
	for i := range data {
		data[i].PodName = getDbPodName(gs.Name, i)
	}
	return data
}

func (r *BackupRecovery) reconcileCronBackup(gs *gsv1.OpenGaussCluster, br *gsv1.OpenGaussBackupRecovery) error {

	//todo: 指定-0节点备份，后续建设动态调整从节点备份
	podName := gs.Name + util.TempBackupPodSuffix

	if equalsWithCronBackup(gs, br, podName) {
		return nil
	}

	// update cr about cron backup or transfer
	modifyBr := br.DeepCopy()
	modifyBr.Spec.Transfer = gs.Spec.BackRecovery.Transfer
	modifyBr.Spec.CronBackup = gsv1.CronBackupData{
		Time:    gs.Spec.BackRecovery.CronBackupTime,
		PodName: podName,
	}
	modifyBr.Spec.Image = gs.Spec.Images.GaussBackupRecovery
	if err := r.K8sClient.UpdateOpenGaussBackupRecoveryObject(modifyBr, br); err != nil {
		return err
	}

	return nil
}

func (r *BackupRecovery) ReconcileBrCronBackup(br *gsv1.OpenGaussBackupRecovery) error {

	cronBackup := br.Spec.CronBackup
	isExistCronJob := true

	cronJob, err := r.K8sClient.GetCronJob(getCronJobName(br.Name), br.Namespace)
	if err != nil {
		if errors.IsNotFound(err) {
			isExistCronJob = false
		} else {
			return err
		}
	}

	if cronBackup.Time == "" {
		// 定时备份已关闭,不做处理
		if !isExistCronJob {
			return nil
		}
		// 关闭定时备份
		if err := r.K8sClient.DeleteCronJob(cronJob); err != nil {
			return err
		}
	} else {
		// Create CronJob
		if !isExistCronJob {
			newCronBackup := newCronJob(br)
			if err := r.K8sClient.Create(newCronBackup); err != nil {
				return err
			}
			return nil
		}
		// Update CronJob
		if isUpdate, modifyCronJob := judgeCronJobMsg(br, cronJob); isUpdate {
			if err := r.K8sClient.PatchCronJob(modifyCronJob, cronJob); err != nil {
				return err
			}
		}
	}

	return nil
}

func newCronJob(br *gsv1.OpenGaussBackupRecovery) *v1.CronJob {
	return &v1.CronJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getCronJobName(br.Name),
			Namespace:       br.Namespace,
			Labels:          br.Labels,
			Annotations:     br.Annotations,
			OwnerReferences: util.MakeBrOwnerRef(br),
		},
		Spec: v1.CronJobSpec{
			Schedule:    br.Spec.CronBackup.Time,
			JobTemplate: cronJobTemplate(br),
		},
	}
}

func cronJobTemplate(br *gsv1.OpenGaussBackupRecovery) v1.JobTemplateSpec {
	ordinal, _ := util.GetPodOrdinal(br.Spec.CronBackup.PodName)
	return v1.JobTemplateSpec{
		//ObjectMeta: metav1.ObjectMeta{
		//	Name:                       getCronJobName(br.Name),
		//	Namespace:                  br.Namespace,
		//	Labels:                     br.Labels,
		//	Annotations:                br.Annotations,
		//},
		// pod亲和、环境变量、镜像、执行命令、资源
		Spec: v1.JobSpec{
			Template: coreV1.PodTemplateSpec{
				Spec: coreV1.PodSpec{
					Volumes: []coreV1.Volume{
						*SetVolumeGaussData(br.Name, ordinal),
					},
					Containers: []coreV1.Container{
						{
							Name:         util.CronBackupContainerName,
							Image:        br.Spec.Image,
							Command:      util.BackupCommand,
							Env:          setBrEnv(br),
							Resources:    backupResources(),
							VolumeMounts: brVolumeMount(),
						},
					},
					Affinity:      brAffinity(br, br.Spec.CronBackup.PodName),
					RestartPolicy: util.BackupRestartPolicyNever,
				},
			},
		},
	}
}

func setBrEnv(br *gsv1.OpenGaussBackupRecovery) []coreV1.EnvVar {
	return []coreV1.EnvVar{
		util.SetOneEnv(util.EnvNameAddress, br.Spec.Transfer.Address),
		util.SetOneEnv(util.EnvNameMode, br.Spec.Transfer.Mode),
	}
}

func brAffinity(br *gsv1.OpenGaussBackupRecovery, podName string) *coreV1.Affinity {
	return &coreV1.Affinity{
		PodAffinity: &coreV1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []coreV1.PodAffinityTerm{
				{
					LabelSelector: &metav1.LabelSelector{
						MatchExpressions: []metav1.LabelSelectorRequirement{
							{
								Key: util.OgcNameKey,
								Values: []string{
									br.Name,
								},
								Operator: util.OperatorIn,
							},
							{
								Key: util.PodNameKey,
								Values: []string{
									podName,
								},
								Operator: util.OperatorIn,
							},
						},
					},
					Namespaces: []string{
						br.Namespace,
					},
					TopologyKey: util.HostnameKey,
				},
			},
		},
	}
}

func brVolumeMount() []coreV1.VolumeMount {
	return []coreV1.VolumeMount{
		{
			Name:      util.VolumeGaussData,
			MountPath: util.MountPathBackupGaussData,
		},
	}
}
func backupResources() coreV1.ResourceRequirements {
	return coreV1.ResourceRequirements{
		Limits: coreV1.ResourceList{
			"cpu":    resource.MustParse(util.BackupLimitCpu),
			"memory": resource.MustParse(util.BackupLimitMem),
		},
		Requests: coreV1.ResourceList{
			"cpu":    resource.MustParse(util.BackupRequestCpu),
			"memory": resource.MustParse(util.BackupRequestMem),
		},
	}
}

func getCronJobName(name string) string {
	return fmt.Sprintf("%s-cron-backup", name)
}

func getManualBackupJobName(podName string) string {
	now := time.Now()
	formatTimeStr := fmt.Sprintf("%d-%d %d:%d:%d\n",
		now.Month(), now.Day(), now.Hour(), now.Minute())

	return fmt.Sprintf("%s-manual-backup", podName+formatTimeStr)
}

func judgeCronJobMsg(br *gsv1.OpenGaussBackupRecovery, cronJob *v1.CronJob) (bool, *v1.CronJob) {
	modifyCj := cronJob.DeepCopy()
	backupContainer := cronJob.Spec.JobTemplate.Spec.Template.Spec.Containers[0]
	envVars := backupContainer.Env
	transfer := br.Spec.Transfer

	// 镜像、时间
	isUpdate := br.Spec.CronBackup.Time != cronJob.Spec.Schedule ||
		br.Spec.Image != backupContainer.Image

	// 环境变量
	for index, envVar := range envVars {
		name := envVar.Name
		switch name {
		case util.EnvNameMode:
			if envVar.Value != transfer.Mode {
				isUpdate = true
				modifyCj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env[index] =
					util.SetOneEnv(util.EnvNameMode, transfer.Mode)
			}
		case util.EnvNameAddress:
			if envVar.Value != transfer.Address {
				isUpdate = true
				modifyCj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Env[index] =
					util.SetOneEnv(util.EnvNameAddress, transfer.Address)
			}
		}
	}

	// update CronJob
	if isUpdate {
		modifyCj.Spec.Schedule = br.Spec.CronBackup.Time
		modifyCj.Spec.JobTemplate.Spec.Template.Spec.Containers[0].Image = br.Spec.Image
	}
	return isUpdate, modifyCj
}

func (r *BackupRecovery) reconcileBrManualBackup(br *gsv1.OpenGaussBackupRecovery) error {
	//todo: 节点缩容后，不会对缩容节点的备份job进行删除
	brBackups := br.Spec.Backups
	modifyBr := br.DeepCopy()
	for i, brBackup := range brBackups {
		brStatus := brBackup.Status
		// 其他状态 跳过
		if brStatus == util.BrStageSucceed || brStatus == util.BrStageFailed {
			continue
		}

		//todo: util.BrStageRunning 处理备份结果
		if brStatus == util.BrStageRunning {
			// pods 如果running，跳过  completed完成，其他 failed
			//if err != nil {
			//	if errors.IsNotFound(err) {
			//		modifyBr.Spec.Backups[i].Status = util.BrStageFailed
			//	} else {
			//		return err
			//	}
			//}

			// 查看pod状态和记录 标记最终状态
			// 如果没有pod，那么failed，message显示
			// 查看备份pod状态，如果是running，那么跳过
			// 查看备份pod状态，如果是completed且日志成功，那么succeed
			// 查看备份pod状态，如果是completed且日志没有成功，那么failed
		}

		// create 创建job
		if brStatus == util.BrStageCreate {
			if _, err := r.K8sClient.GetJob(getManualBackupJobName(brBackup.PodName), br.Namespace); err != nil {
				if !errors.IsNotFound(err) {
					return err
				}
				// 不存在 create job
				newBackup := newBackupJob(br, brBackup)
				if err := r.K8sClient.Create(newBackup); err != nil {
					return err
				}
			}
			// set status
			modifyBr.Spec.Backups[i].Status = util.BrStageRunning
			modifyBr.Spec.Backups[i].JobName = getManualBackupJobName(brBackup.PodName)
			if err := r.K8sClient.UpdateOpenGaussBackupRecoveryObject(modifyBr, br); err != nil {
				return err
			}
			continue
		}

		// "" 删除备份 job，去除其他字段
		if brStatus == util.BrStageStop {
			job, err := r.K8sClient.GetJob(getManualBackupJobName(brBackup.PodName), br.Namespace)
			if err != nil {
				if errors.IsNotFound(err) {
					continue
				}
				return err
			}
			if err := r.K8sClient.DeleteJob(job); err != nil {
				return err
			}
		}
	}

	return nil
}

func newBackupJob(br *gsv1.OpenGaussBackupRecovery, bd gsv1.BrData) *v1.Job {
	ordinal, _ := util.GetPodOrdinal(bd.PodName)
	return &v1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:            getManualBackupJobName(bd.PodName),
			Namespace:       br.Namespace,
			OwnerReferences: util.MakeBrOwnerRef(br),
		},
		Spec: v1.JobSpec{
			Template: coreV1.PodTemplateSpec{
				Spec: coreV1.PodSpec{
					Volumes: []coreV1.Volume{
						*SetVolumeGaussData(br.Name, ordinal),
					},
					Containers: []coreV1.Container{
						{
							Name:         util.ManualBackupContainerName,
							Image:        br.Spec.Image,
							Command:      util.BackupCommand,
							Env:          setBrEnv(br),
							Resources:    backupResources(),
							VolumeMounts: brVolumeMount(),
						},
					},
					Affinity:      brAffinity(br, bd.PodName),
					RestartPolicy: util.BackupRestartPolicyNever,
				},
			},
		},
	}
}

func (r *BackupRecovery) reconcileBrManualRecovery(br *gsv1.OpenGaussBackupRecovery) error {

	return nil
}

func equalsWithCronBackup(gs *gsv1.OpenGaussCluster, br *gsv1.OpenGaussBackupRecovery, podName string) bool {
	backRecovery := gs.Spec.BackRecovery
	brSpec := br.Spec
	if !equalsTransfer(backRecovery.Transfer, brSpec.Transfer) ||
		backRecovery.CronBackupTime != brSpec.CronBackup.Time ||
		brSpec.CronBackup.PodName != podName ||
		brSpec.Image != gs.Spec.Images.GaussBackupRecovery {
		return false
	}
	return true
}

func equalsTransfer(gsTransfer gsv1.Transfer, brTransfer gsv1.Transfer) bool {
	if gsTransfer.Address != brTransfer.Address || gsTransfer.Mode != brTransfer.Mode {
		return false
	}
	return true
}

func isEmpty(backRecovery gsv1.BackRecoveryTemplate) bool {
	return reflect.DeepEqual(backRecovery, gsv1.BackRecoveryTemplate{})
}
