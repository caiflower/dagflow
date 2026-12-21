package model

import (
	"fmt"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/uptrace/bun"
)

// SubtaskBak represents a row in the partitioned subtask_archive table.
type SubtaskBak struct {
	bun.BaseModel `bun:"table:subtask_archive"`
	ID            string     `bun:"id,pk,notnull" json:"id"`
	TaskID        string     `bun:"task_id,notnull" json:"taskID"`
	TaskName      string     `bun:"task_name,notnull" json:"taskName"`
	TriggerMode   string     `bun:"trigger_mode,notnull" json:"triggerMode"`
	Priority      int        `bun:"priority,notnull" json:"priority"`
	Timeout       int        `bun:"timeout,notnull" json:"timeout"`
	Input         string     `bun:"input,type:text" json:"input"`
	Output        string     `bun:"output,type:text" json:"output"`
	State         string     `bun:"state,notnull" json:"state"`
	Worker        string     `bun:"worker,notnull" json:"worker"`
	Retry         int8       `bun:"retry,notnull" json:"retry"`
	RetryInterval int32      `bun:"retry_interval,notnull" json:"retryInterval"`
	Rollback      string     `bun:"rollback,notnull" json:"rollback"`
	LastRunTime   basic.Time `bun:"last_run_time" json:"lastRunTime"`
	ReadyTime     basic.Time `bun:"ready_time" json:"readyTime"`
	StartTime     basic.Time `bun:"start_time" json:"startTime"`
	FinishTime    basic.Time `bun:"finish_time" json:"finishTime"`
	Settings      string     `bun:"settings,notnull,type:varchar(4096)" json:"settings"`
	CallbackToken string     `bun:"callback_token,notnull" json:"callbackToken"`
	ArchiveTime   time.Time  `bun:"archive_time,pk,notnull,type:datetime" json:"archiveTime"`
}

type SubtaskBakFilter struct {
	Page        int      `json:"page"`
	PageSize    int      `json:"pageSize"`
	DisablePage bool     `json:"disablePage"`
	Orders      []string `json:"orders,omitempty"`

	ID            []string     `json:"id,omitempty"`
	TaskID        []string     `json:"taskID,omitempty"`
	TaskName      []string     `json:"taskName,omitempty"`
	Input         []string     `json:"input,omitempty"`
	Output        []string     `json:"output,omitempty"`
	State         []string     `json:"state,omitempty"`
	Worker        []string     `json:"worker,omitempty"`
	Retry         []int8       `json:"retry,omitempty"`
	RetryInterval []int32      `json:"retryInterval,omitempty"`
	Rollback      []string     `json:"rollback,omitempty"`
	LastRunTime   []basic.Time `json:"lastRunTime,omitempty"`
	LastRunTimeOp string       `json:"lastRunTimeOp,omitempty"`
}

func (f *SubtaskBakFilter) GetPage() (offset int, limit int, disable bool) {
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

func (f *SubtaskBakFilter) WithID(v ...string) *SubtaskBakFilter {
	f.ID = v
	return f
}

func (f *SubtaskBakFilter) WithTaskID(v ...string) *SubtaskBakFilter {
	f.TaskID = v
	return f
}

func (f *SubtaskBakFilter) WithTaskName(v ...string) *SubtaskBakFilter {
	f.TaskName = v
	return f
}

func (f *SubtaskBakFilter) WithInput(v ...string) *SubtaskBakFilter {
	f.Input = v
	return f
}

func (f *SubtaskBakFilter) WithOutput(v ...string) *SubtaskBakFilter {
	f.Output = v
	return f
}

func (f *SubtaskBakFilter) WithState(v ...string) *SubtaskBakFilter {
	f.State = v
	return f
}

func (f *SubtaskBakFilter) WithWorker(v ...string) *SubtaskBakFilter {
	f.Worker = v
	return f
}

func (f *SubtaskBakFilter) WithRetry(v ...int8) *SubtaskBakFilter {
	f.Retry = v
	return f
}

func (f *SubtaskBakFilter) WithRetryInterval(v ...int32) *SubtaskBakFilter {
	f.RetryInterval = v
	return f
}

func (f *SubtaskBakFilter) WithRollback(v ...string) *SubtaskBakFilter {
	f.Rollback = v
	return f
}

func (f *SubtaskBakFilter) WithLastRunTimeOp(op string, v basic.Time) *SubtaskBakFilter {
	f.LastRunTime = []basic.Time{v}
	f.LastRunTimeOp = op
	return f
}

func (f *SubtaskBakFilter) WithLastRunTime(v ...basic.Time) *SubtaskBakFilter {
	f.LastRunTime = v
	return f
}

func (f *SubtaskBakFilter) WithPage(page int) *SubtaskBakFilter {
	f.Page = page
	return f
}

func (f *SubtaskBakFilter) WithPageSize(pageSize int) *SubtaskBakFilter {
	f.PageSize = pageSize
	return f
}

func (f *SubtaskBakFilter) WithDisablePage(disable bool) *SubtaskBakFilter {
	f.DisablePage = disable
	return f
}

func (f *SubtaskBakFilter) WithOrders(orders ...string) *SubtaskBakFilter {
	f.Orders = orders
	return f
}

func (f *SubtaskBakFilter) Filter(db bun.IDB) *bun.SelectQuery {
	q := db.NewSelect()
	if len(f.ID) > 0 {
		if len(f.ID) == 1 {
			q.Where("id = ?", f.ID[0])
		} else {
			q.Where("id IN (?)", bun.In(f.ID))
		}
	}
	if len(f.TaskID) > 0 {
		if len(f.TaskID) == 1 {
			q.Where("task_id = ?", f.TaskID[0])
		} else {
			q.Where("task_id IN (?)", bun.In(f.TaskID))
		}
	}
	if len(f.TaskName) > 0 {
		if len(f.TaskName) == 1 {
			q.Where("task_name = ?", f.TaskName[0])
		} else {
			q.Where("task_name IN (?)", bun.In(f.TaskName))
		}
	}
	if len(f.Input) > 0 {
		if len(f.Input) == 1 {
			q.Where("input = ?", f.Input[0])
		} else {
			q.Where("input IN (?)", bun.In(f.Input))
		}
	}
	if len(f.Output) > 0 {
		if len(f.Output) == 1 {
			q.Where("output = ?", f.Output[0])
		} else {
			q.Where("output IN (?)", bun.In(f.Output))
		}
	}
	if len(f.State) > 0 {
		if len(f.State) == 1 {
			q.Where("state = ?", f.State[0])
		} else {
			q.Where("state IN (?)", bun.In(f.State))
		}
	}
	if len(f.Worker) > 0 {
		if len(f.Worker) == 1 {
			q.Where("worker = ?", f.Worker[0])
		} else {
			q.Where("worker IN (?)", bun.In(f.Worker))
		}
	}
	if len(f.Retry) > 0 {
		if len(f.Retry) == 1 {
			q.Where("retry = ?", f.Retry[0])
		} else {
			q.Where("retry IN (?)", bun.In(f.Retry))
		}
	}
	if len(f.RetryInterval) > 0 {
		if len(f.RetryInterval) == 1 {
			q.Where("retry_interval = ?", f.RetryInterval[0])
		} else {
			q.Where("retry_interval IN (?)", bun.In(f.RetryInterval))
		}
	}
	if len(f.Rollback) > 0 {
		if len(f.Rollback) == 1 {
			q.Where("rollback = ?", f.Rollback[0])
		} else {
			q.Where("rollback IN (?)", bun.In(f.Rollback))
		}
	}
	if len(f.LastRunTime) > 0 {
		if len(f.LastRunTime) == 1 {
			q.Where(fmt.Sprintf("last_run_time %s ?", f.LastRunTimeOp), f.LastRunTime[0].Time())
		} else if len(f.LastRunTime) == 2 {
			q.Where("last_run_time BETWEEN ? AND ?", f.LastRunTime[0].Time(), f.LastRunTime[1].Time())
		}
	}
	if len(f.Orders) > 0 {
		q.Order(f.Orders...)
	} else {
		q.Order("id desc")
	}
	return q
}
