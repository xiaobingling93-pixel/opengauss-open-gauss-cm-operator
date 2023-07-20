package controller

import (
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	gsv1 "openGauss-operator/api/v1"
	"openGauss-operator/internal/util"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func OpenGaussClusterDeleteHandler(event event.DeleteEvent, limitingInterface workqueue.RateLimitingInterface) {
	if gs, ok := event.Object.(*gsv1.OpenGaussCluster); ok {
		if util.NetworkTypeNodePort == gs.Spec.NetworkType {
			// 删除ip记录
			//gs.Status
		}
	}
}

func PodUpdateHandler(event event.UpdateEvent, limitingInterface workqueue.RateLimitingInterface) {
	for _, ref := range event.ObjectNew.GetOwnerReferences() {
		if ref.Kind == util.OpenGaussClusterKind && ref.APIVersion == util.OpenGaussClusterApiVersion {
			// Add queue
			limitingInterface.Add(reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: event.ObjectNew.GetNamespace(),
					Name:      ref.Name,
				},
			})
		}
	}
}

func PodDeleteHandler(event event.DeleteEvent, limitingInterface workqueue.RateLimitingInterface) {
	for _, ref := range event.Object.GetOwnerReferences() {
		if ref.Kind == util.OpenGaussClusterKind && ref.APIVersion == util.OpenGaussClusterApiVersion {
			// // Add queue
			limitingInterface.Add(reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: event.Object.GetNamespace(),
					Name:      ref.Name,
				},
			})
		}
	}
}

func JobUpdateHandler(event event.UpdateEvent, limitingInterface workqueue.RateLimitingInterface) {
	for _, ref := range event.ObjectNew.GetOwnerReferences() {
		if ref.Kind == util.OpenGaussClusterBrKind && ref.APIVersion == util.OpenGaussClusterApiVersion {
			// Add queue
			limitingInterface.Add(reconcile.Request{
				NamespacedName: types.NamespacedName{
					Namespace: event.ObjectNew.GetNamespace(),
					Name:      ref.Name,
				},
			})
		}
	}
}
