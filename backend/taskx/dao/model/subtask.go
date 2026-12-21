package model

import (
	"fmt"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/uptrace/bun"
)

// Subtask represents a row in the subtask table.
type Subtask struct {
	bun.BaseModel `bun:"table:subtask"`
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
}

type SubtaskFilter struct {
	Page        int      `json:"page"`
	PageSize    int      `json:"pageSize"`
	DisablePage bool     `json:"disablePage"`
	Orders      []string `json:"orders,omitempty"`

	ID            []string     `json:"id,omitempty"`
	TaskID        []string     `json:"taskID,omitempty"`
	TaskName      []string     `json:"taskName,omitempty"`
	TriggerMode   []string     `json:"triggerMode,omitempty"`
	Priority      []int        `json:"priority,omitempty"`
	Timeout       []int        `json:"timeout,omitempty"`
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

func (f *SubtaskFilter) GetPage() (offset int, limit int, disable bool) {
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

func (f *SubtaskFilter) WithID(v ...string) *SubtaskFilter {
	f.ID = v
	return f
}

func (f *SubtaskFilter) WithTaskID(v ...string) *SubtaskFilter {
	f.TaskID = v
	return f
}

func (f *SubtaskFilter) WithTaskName(v ...string) *SubtaskFilter {
	f.TaskName = v
	return f
}

func (f *SubtaskFilter) WithTriggerMode(v ...string) *SubtaskFilter {
	f.TriggerMode = v
	return f
}

func (f *SubtaskFilter) WithPriority(v ...int) *SubtaskFilter {
	f.Priority = v
	return f
}

func (f *SubtaskFilter) WithTimeout(v ...int) *SubtaskFilter {
	f.Timeout = v
	return f
}

func (f *SubtaskFilter) WithInput(v ...string) *SubtaskFilter {
	f.Input = v
	return f
}

func (f *SubtaskFilter) WithOutput(v ...string) *SubtaskFilter {
	f.Output = v
	return f
}

func (f *SubtaskFilter) WithState(v ...string) *SubtaskFilter {
	f.State = v
	return f
}

func (f *SubtaskFilter) WithWorker(v ...string) *SubtaskFilter {
	f.Worker = v
	return f
}

func (f *SubtaskFilter) WithRetry(v ...int8) *SubtaskFilter {
	f.Retry = v
	return f
}

func (f *SubtaskFilter) WithRetryInterval(v ...int32) *SubtaskFilter {
	f.RetryInterval = v
	return f
}

func (f *SubtaskFilter) WithRollback(v ...string) *SubtaskFilter {
	f.Rollback = v
	return f
}

func (f *SubtaskFilter) WithLastRunTimeOp(op string, v basic.Time) *SubtaskFilter {
	f.LastRunTime = []basic.Time{v}
	f.LastRunTimeOp = op
	return f
}

func (f *SubtaskFilter) WithLastRunTime(start, end basic.Time) *SubtaskFilter {
	f.LastRunTime = []basic.Time{start, end}
	return f
}

func (f *SubtaskFilter) WithPage(page int) *SubtaskFilter {
	f.Page = page
	return f
}

func (f *SubtaskFilter) WithPageSize(pageSize int) *SubtaskFilter {
	f.PageSize = pageSize
	return f
}

func (f *SubtaskFilter) WithDisablePage(disable bool) *SubtaskFilter {
	f.DisablePage = disable
	return f
}

func (f *SubtaskFilter) WithOrders(orders ...string) *SubtaskFilter {
	f.Orders = orders
	return f
}

func (f *SubtaskFilter) Filter(db bun.IDB) *bun.SelectQuery {
	q := db.NewSelect()
	if len(f.ID) > 0 {
		if len(f.ID) == 1 {
			q.Where("id = ?", f.ID[0])
		} else {
			q.Where("id IN (?)", bun.List(f.ID))
		}
	}
	if len(f.TaskID) > 0 {
		if len(f.TaskID) == 1 {
			q.Where("task_id = ?", f.TaskID[0])
		} else {
			q.Where("task_id IN (?)", bun.List(f.TaskID))
		}
	}
	if len(f.TaskName) > 0 {
		if len(f.TaskName) == 1 {
			q.Where("task_name = ?", f.TaskName[0])
		} else {
			q.Where("task_name IN (?)", bun.List(f.TaskName))
		}
	}
	if len(f.TriggerMode) > 0 {
		if len(f.TriggerMode) == 1 {
			q.Where("trigger_mode = ?", f.TriggerMode[0])
		} else {
			q.Where("trigger_mode IN (?)", bun.List(f.TriggerMode))
		}
	}
	if len(f.Priority) > 0 {
		if len(f.Priority) == 1 {
			q.Where("priority = ?", f.Priority[0])
		} else {
			q.Where("priority IN (?)", bun.List(f.Priority))
		}
	}
	if len(f.Timeout) > 0 {
		if len(f.Timeout) == 1 {
			q.Where("timeout = ?", f.Timeout[0])
		} else {
			q.Where("timeout IN (?)", bun.List(f.Timeout))
		}
	}
	if len(f.Input) > 0 {
		if len(f.Input) == 1 {
			q.Where("input = ?", f.Input[0])
		} else {
			q.Where("input IN (?)", bun.List(f.Input))
		}
	}
	if len(f.Output) > 0 {
		if len(f.Output) == 1 {
			q.Where("output = ?", f.Output[0])
		} else {
			q.Where("output IN (?)", bun.List(f.Output))
		}
	}
	if len(f.State) > 0 {
		if len(f.State) == 1 {
			q.Where("state = ?", f.State[0])
		} else {
			q.Where("state IN (?)", bun.List(f.State))
		}
	}
	if len(f.Worker) > 0 {
		if len(f.Worker) == 1 {
			q.Where("worker = ?", f.Worker[0])
		} else {
			q.Where("worker IN (?)", bun.List(f.Worker))
		}
	}
	if len(f.Retry) > 0 {
		if len(f.Retry) == 1 {
			q.Where("retry = ?", f.Retry[0])
		} else {
			q.Where("retry IN (?)", bun.List(f.Retry))
		}
	}
	if len(f.RetryInterval) > 0 {
		if len(f.RetryInterval) == 1 {
			q.Where("retry_interval = ?", f.RetryInterval[0])
		} else {
			q.Where("retry_interval IN (?)", bun.List(f.RetryInterval))
		}
	}
	if len(f.Rollback) > 0 {
		if len(f.Rollback) == 1 {
			q.Where("rollback = ?", f.Rollback[0])
		} else {
			q.Where("rollback IN (?)", bun.List(f.Rollback))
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
