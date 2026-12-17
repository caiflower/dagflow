package service

import "testing"

func fp(v float64) *float64 { return &v }

func TestOverallProgress(t *testing.T) {
	sorted := []topoNodeMeta{
		{ID: "s", Type: "start"},
		{ID: "a", Type: "task", Weight: fp(50)},
		{ID: "b", Type: "task"},
		{ID: "c", Type: "task"},
		{ID: "e", Type: "end"},
	}
	w := resolveProgressWeights(sorted)
	if w["a"] != 50 || w["b"] != 25 || w["c"] != 25 {
		t.Fatalf("weights: %v", w)
	}
	nodes := []NodeStatus{
		{ID: "a", State: "succeeded", ProgressWeight: w["a"]},
		{ID: "b", State: "waiting", Progress: 40, ProgressWeight: w["b"]},
		{ID: "c", State: "pending", ProgressWeight: w["c"]},
	}
	if got := computeOverallProgress(nodes); got != 60 {
		t.Fatalf("progress = %d", got)
	}
	eq := resolveProgressWeights([]topoNodeMeta{{ID: "a", Type: "task"}, {ID: "b", Type: "task"}, {ID: "c", Type: "task"}, {ID: "d", Type: "task"}})
	if eq["a"] != 25 {
		t.Fatalf("equal: %v", eq)
	}
}
