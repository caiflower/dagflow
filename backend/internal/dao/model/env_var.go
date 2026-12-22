package model

import (
	"time"

	"github.com/uptrace/bun"
)

// GroupEnvVar stores an encrypted group-scoped environment variable for script execution.
type GroupEnvVar struct {
	bun.BaseModel `bun:"table:group_env_var"`
	ID            string    `bun:"id,pk,notnull,type:varchar(64)" json:"id"`
	GroupID       string    `bun:"group_id,notnull,type:varchar(64)" json:"groupID"`
	Key           string    `bun:"env_key,notnull,type:varchar(128)" json:"key"`
	ValueCipher   string    `bun:"value_cipher,notnull,type:text" json:"-"`
	Description   string    `bun:"description,notnull,default:'',type:varchar(512)" json:"description"`
	CreatedBy     string    `bun:"created_by,notnull,default:'',type:varchar(64)" json:"createdBy"`
	CreateTime    time.Time `bun:"create_time,notnull" json:"createTime"`
	UpdateTime    time.Time `bun:"update_time,notnull" json:"updateTime"`
}
