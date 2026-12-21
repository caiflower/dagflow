package model

import (
	"fmt"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/uptrace/bun"
)

// Task represents a row in the task table.
type Task struct {
	bun.BaseModel    `bun:"table:task"`
	ID               string     `bun:"id,pk,notnull" json:"id"`
	RequestID        string     `bun:"request_id,notnull" json:"requestID"`
	TaskName         string     `bun:"task_name,notnull" json:"taskName"`
	Worker           string     `bun:"worker,notnull" json:"worker"`
	Urgent           bool       `bun:"urgent,notnull" json:"urgent"`
	State            string     `bun:"state,notnull" json:"state"`
	CreateTime       basic.Time `bun:"create_time" json:"createTime"`
	LastRunTime      basic.Time `bun:"last_run_time" json:"lastRunTime"`
	ExecuteTime      basic.Time `bun:"execute_time" json:"executeTime"`
	FirstRunTime     basic.Time `bun:"first_run_time" json:"firstRunTime"`
	FinishTime       basic.Time `bun:"finish_time" json:"finishTime"`
	AffinityType     string     `bun:"affinity_type,notnull" json:"affinityType"`
	PrimaryWorker    string     `bun:"primary_worker,notnull" json:"primaryWorker"`
	RollbackStrategy string     `bun:"rollback_strategy,notnull" json:"rollbackStrategy"`
	ShardID          int32      `bun:"shard_id,notnull" json:"shardID"`
}

type TaskFilter struct {
	Page        int      `json:"page"`
	PageSize    int      `json:"pageSize"`
	DisablePage bool     `json:"disablePage"`
	Orders      []string `json:"orders,omitempty"`

	ID               []string     `json:"id,omitempty"`
	RequestID        []string     `json:"requestID,omitempty"`
	TaskName         []string     `json:"taskName,omitempty"`
	Worker           []string     `json:"worker,omitempty"`
	Urgent           []bool       `json:"urgent,omitempty"`
	State            []string     `json:"state,omitempty"`
	CreateTime       []basic.Time `json:"createTime,omitempty"`
	CreateTimeOp     string       `json:"createTimeOp,omitempty"`
	LastRunTime      []basic.Time `json:"lastRunTime,omitempty"`
	LastRunTimeOp    string       `json:"lastRunTimeOp,omitempty"`
	ExecuteTime      []basic.Time `json:"executeTime,omitempty"`
	ExecuteTimeOp    string       `json:"executeTimeOp,omitempty"`
	AffinityType     []string     `json:"affinityType,omitempty"`
	PrimaryWorker    []string     `json:"primaryWorker,omitempty"`
	RollbackStrategy []string     `json:"rollbackStrategy,omitempty"`
}

func (f *TaskFilter) GetPage() (offset int, limit int, disable bool) {
	if f.DisablePage {
		return 0, 0, true
	}
	page := f.Page
	if page <= 0 {
		page = 1
	}
	size := f.PageSize
	if size <= 0 {
		size = 10
	}
	return (page - 1) * size, size, false
}

func (f *TaskFilter) WithID(v ...string) *TaskFilter {
	f.ID = v
	return f
}

func (f *TaskFilter) WithRequestID(v ...string) *TaskFilter {
	f.RequestID = v
	return f
}

func (f *TaskFilter) WithTaskName(v ...string) *TaskFilter {
	f.TaskName = v
	return f
}

func (f *TaskFilter) WithWorker(v ...string) *TaskFilter {
	f.Worker = v
	return f
}

func (f *TaskFilter) WithUrgent(v ...bool) *TaskFilter {
	f.Urgent = v
	return f
}

func (f *TaskFilter) WithState(v ...string) *TaskFilter {
	f.State = v
	return f
}

func (f *TaskFilter) WithCreateTimeOp(op string, v basic.Time) *TaskFilter {
	f.CreateTime = []basic.Time{v}
	f.CreateTimeOp = op
	return f
}

func (f *TaskFilter) WithCreateTime(start, end basic.Time) *TaskFilter {
	f.CreateTime = []basic.Time{start, end}
	return f
}

func (f *TaskFilter) WithLastRunTimeOp(op string, v basic.Time) *TaskFilter {
	f.LastRunTime = []basic.Time{v}
	f.LastRunTimeOp = op
	return f
}

func (f *TaskFilter) WithLastRunTime(start, end basic.Time) *TaskFilter {
	f.LastRunTime = []basic.Time{start, end}
	return f
}

func (f *TaskFilter) WithExecuteTimeOp(op string, v basic.Time) *TaskFilter {
	f.ExecuteTime = []basic.Time{v}
	f.ExecuteTimeOp = op
	return f
}

func (f *TaskFilter) WithExecuteTime(start, end basic.Time) *TaskFilter {
	f.ExecuteTime = []basic.Time{start, end}
	return f
}

func (f *TaskFilter) WithAffinityType(v ...string) *TaskFilter {
	f.AffinityType = v
	return f
}

func (f *TaskFilter) WithPrimaryWorker(v ...string) *TaskFilter {
	f.PrimaryWorker = v
	return f
}

func (f *TaskFilter) WithRollbackStrategy(v ...string) *TaskFilter {
	f.RollbackStrategy = v
	return f
}

func (f *TaskFilter) WithPage(page int) *TaskFilter {
	f.Page = page
	return f
}

func (f *TaskFilter) WithPageSize(pageSize int) *TaskFilter {
	f.PageSize = pageSize
	return f
}

func (f *TaskFilter) WithDisablePage(disable bool) *TaskFilter {
	f.DisablePage = disable
	return f
}

func (f *TaskFilter) WithOrders(orders ...string) *TaskFilter {
	f.Orders = orders
	return f
}

func (f *TaskFilter) Filter(db bun.IDB) *bun.SelectQuery {
	q := db.NewSelect()
	if len(f.ID) > 0 {
		if len(f.ID) == 1 {
			q.Where("id = ?", f.ID[0])
		} else {
			q.Where("id IN (?)", bun.List(f.ID))
		}
	}
	if len(f.RequestID) > 0 {
		if len(f.RequestID) == 1 {
			q.Where("request_id = ?", f.RequestID[0])
		} else {
			q.Where("request_id IN (?)", bun.List(f.RequestID))
		}
	}
	if len(f.TaskName) > 0 {
		if len(f.TaskName) == 1 {
			q.Where("task_name = ?", f.TaskName[0])
		} else {
			q.Where("task_name IN (?)", bun.List(f.TaskName))
		}
	}
	if len(f.Worker) > 0 {
		if len(f.Worker) == 1 {
			q.Where("worker = ?", f.Worker[0])
		} else {
			q.Where("worker IN (?)", bun.List(f.Worker))
		}
	}
	if len(f.Urgent) > 0 {
		if len(f.Urgent) == 1 {
			q.Where("urgent = ?", f.Urgent[0])
		} else {
			q.Where("urgent IN (?)", bun.List(f.Urgent))
		}
	}
	if len(f.State) > 0 {
		if len(f.State) == 1 {
			q.Where("state = ?", f.State[0])
		} else {
			q.Where("state IN (?)", bun.List(f.State))
		}
	}
	if len(f.CreateTime) > 0 {
		if len(f.CreateTime) == 1 {
			q.Where(fmt.Sprintf("create_time %s ?", f.CreateTimeOp), f.CreateTime[0].Time())
		} else if len(f.CreateTime) == 2 {
			q.Where("create_time BETWEEN ? AND ?", f.CreateTime[0].Time(), f.CreateTime[1].Time())
		}
	}
	if len(f.LastRunTime) > 0 {
		if len(f.LastRunTime) == 1 {
			q.Where(fmt.Sprintf("last_run_time %s ?", f.LastRunTimeOp), f.LastRunTime[0].Time())
		} else if len(f.LastRunTime) == 2 {
			q.Where("last_run_time BETWEEN ? AND ?", f.LastRunTime[0].Time(), f.LastRunTime[1].Time())
		}
	}
	if len(f.ExecuteTime) > 0 {
		if len(f.ExecuteTime) == 1 {
			q.Where(fmt.Sprintf("execute_time %s ?", f.ExecuteTimeOp), f.ExecuteTime[0].Time())
		} else if len(f.ExecuteTime) == 2 {
			q.Where("execute_time BETWEEN ? AND ?", f.ExecuteTime[0].Time(), f.ExecuteTime[1].Time())
		}
	}
	if len(f.AffinityType) > 0 {
		if len(f.AffinityType) == 1 {
			q.Where("affinity_type = ?", f.AffinityType[0])
		} else {
			q.Where("affinity_type IN (?)", bun.List(f.AffinityType))
		}
	}
	if len(f.PrimaryWorker) > 0 {
		if len(f.PrimaryWorker) == 1 {
			q.Where("primary_worker = ?", f.PrimaryWorker[0])
		} else {
			q.Where("primary_worker IN (?)", bun.List(f.PrimaryWorker))
		}
	}
	if len(f.RollbackStrategy) > 0 {
		if len(f.RollbackStrategy) == 1 {
			q.Where("rollback_strategy = ?", f.RollbackStrategy[0])
		} else {
			q.Where("rollback_strategy IN (?)", bun.List(f.RollbackStrategy))
		}
	}
	if len(f.Orders) > 0 {
		q.Order(f.Orders...)
	} else {
		q.Order("id desc")
	}
	return q
}
