package sqld

// TableConfig configures the physical table names for taskx DAO models.
// Prefix is prepended to default table names for any field left empty.
type TableConfig struct {
	Prefix          string `yaml:"prefix" json:"prefix"`
	Task            string `yaml:"task" json:"task" default:"task"`
	Subtask         string `yaml:"subtask" json:"subtask" default:"subtask"`
	TaskBak         string `yaml:"taskBak" json:"taskBak" default:"task_archive"`
	SubtaskBak      string `yaml:"subtaskBak" json:"subtaskBak" default:"subtask_archive"`
	TaskEdge        string `yaml:"taskEdge" json:"taskEdge" default:"task_edge"`
	TaskEdgeArchive string `yaml:"taskEdgeArchive" json:"taskEdgeArchive" default:"task_edge_archive"`
}

func DefaultTableConfig() *TableConfig {
	return &TableConfig{
		Task:            "task",
		Subtask:         "subtask",
		TaskBak:         "task_archive",
		SubtaskBak:      "subtask_archive",
		TaskEdge:        "task_edge",
		TaskEdgeArchive: "task_edge_archive",
	}
}

func (c *TableConfig) Normalize() *TableConfig {
	if c == nil {
		return DefaultTableConfig()
	}
	cp := *c
	prefix := cp.Prefix
	if cp.Task == "" {
		cp.Task = prefix + "task"
	}
	if cp.Subtask == "" {
		cp.Subtask = prefix + "subtask"
	}
	if cp.TaskBak == "" {
		cp.TaskBak = prefix + "task_archive"
	}
	if cp.SubtaskBak == "" {
		cp.SubtaskBak = prefix + "subtask_archive"
	}
	if cp.TaskEdge == "" {
		cp.TaskEdge = prefix + "task_edge"
	}
	if cp.TaskEdgeArchive == "" {
		cp.TaskEdgeArchive = prefix + "task_edge_archive"
	}
	return &cp
}
