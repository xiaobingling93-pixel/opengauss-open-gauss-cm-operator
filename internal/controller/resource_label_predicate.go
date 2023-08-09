package controller

import (
	"sigs.k8s.io/controller-runtime/pkg/event"
)

var OperatorName string

func SetOperatorName(s string) {
	OperatorName = s
}

//func BuildPredicate() builder.Predicates {
//	var _ResourceLabelPredicate = &ResourceLabelPredicate{}
//	predicate := builder.WithPredicates(_ResourceLabelPredicate)
//	return predicate
//}

type ResourceLabelPredicate struct {
}

func (r ResourceLabelPredicate) Create(event event.CreateEvent) bool {
	if ContainsLabel(event.Object.GetLabels()) {
		return true
	}
	return false
}

func (r ResourceLabelPredicate) Delete(event event.DeleteEvent) bool {
	if ContainsLabel(event.Object.GetLabels()) {
		return true
	}
	return false
}

func (r ResourceLabelPredicate) Update(event event.UpdateEvent) bool {
	if ContainsLabel(event.ObjectOld.GetLabels()) {
		return true
	}
	return false
}

func (r ResourceLabelPredicate) Generic(event event.GenericEvent) bool {
	if ContainsLabel(event.Object.GetLabels()) {
		return true
	}
	return false
}

func ContainsLabel(m map[string]string) bool {
	if m["ogc-operator-name"] == OperatorName {
		return true
	}
	return false
}
