package model

import (
	"time"

	"github.com/uptrace/bun"
)

const (
	AuthTypeLocal = "local"
	AuthTypeSSO   = "sso"

	DefaultGroupID   = "default"
	DefaultGroupCode = "default"
	DefaultGroupName = "Default"

	BuiltinRoleIDRD     = "role_rd"
	BuiltinRoleIDPM     = "role_pm"
	BuiltinRoleIDViewer = "role_viewer"
)

// SysUser represents a system user (sole initialized local admin or SSO-provisioned user).
type SysUser struct {
	bun.BaseModel `bun:"table:sys_user"`
	ID            string     `bun:"id,pk,notnull,type:varchar(64)" json:"id"`
	Username      string     `bun:"username,notnull,type:varchar(128)" json:"username"`
	DisplayName   string     `bun:"display_name,notnull,default:'',type:varchar(128)" json:"displayName"`
	Email         string     `bun:"email,notnull,default:'',type:varchar(255)" json:"email"`
	AuthType      string     `bun:"auth_type,notnull,type:varchar(16)" json:"authType"`
	PasswordHash  string     `bun:"password_hash,notnull,default:'',type:varchar(255)" json:"-"`
	SSOProvider   string     `bun:"sso_provider,notnull,default:'',type:varchar(64)" json:"ssoProvider,omitempty"`
	SSOSubject    string     `bun:"sso_subject,notnull,default:'',type:varchar(255)" json:"ssoSubject,omitempty"`
	IsSuperAdmin  int8       `bun:"is_super_admin,notnull,default:0" json:"isSuperAdmin"`
	Status        int8       `bun:"status,notnull,default:1" json:"status"`
	LastLoginAt   *time.Time `bun:"last_login_at" json:"lastLoginAt,omitempty"`
	CreateTime    time.Time  `bun:"create_time,notnull" json:"createTime"`
	UpdateTime    time.Time  `bun:"update_time,notnull" json:"updateTime"`
}

// SysGroup represents a business data isolation workspace (Flow, Execution, Workers).
type SysGroup struct {
	bun.BaseModel `bun:"table:sys_group"`
	ID            string    `bun:"id,pk,notnull,type:varchar(64)" json:"id"`
	Code          string    `bun:"code,notnull,type:varchar(64)" json:"code"`
	Name          string    `bun:"name,notnull,type:varchar(128)" json:"name"`
	Description   string    `bun:"description,notnull,default:'',type:varchar(512)" json:"description"`
	Status        int8      `bun:"status,notnull,default:1" json:"status"`
	CreateTime    time.Time `bun:"create_time,notnull" json:"createTime"`
	UpdateTime    time.Time `bun:"update_time,notnull" json:"updateTime"`
}

// SysRole defines a reusable menu permission role (global when GroupID is empty, or group-scoped).
type SysRole struct {
	bun.BaseModel `bun:"table:sys_role"`
	ID            string    `bun:"id,pk,notnull,type:varchar(64)" json:"id"`
	GroupID       string    `bun:"group_id,notnull,default:'',type:varchar(64)" json:"groupID"`
	Code          string    `bun:"code,notnull,type:varchar(64)" json:"code"`
	Name          string    `bun:"name,notnull,type:varchar(128)" json:"name"`
	Description   string    `bun:"description,notnull,default:'',type:varchar(512)" json:"description"`
	IsBuiltin     int8      `bun:"is_builtin,notnull,default:0" json:"isBuiltin"`
	Status        int8      `bun:"status,notnull,default:1" json:"status"`
	CreateTime    time.Time `bun:"create_time,notnull" json:"createTime"`
	UpdateTime    time.Time `bun:"update_time,notnull" json:"updateTime"`
}

// SysRoleMenu maps a role to an allowed menu key.
type SysRoleMenu struct {
	bun.BaseModel `bun:"table:sys_role_menu"`
	ID            int64     `bun:"id,pk,autoincrement" json:"id"`
	RoleID        string    `bun:"role_id,notnull,type:varchar(64)" json:"roleID"`
	MenuKey       string    `bun:"menu_key,notnull,type:varchar(64)" json:"menuKey"`
	CreateTime    time.Time `bun:"create_time,notnull" json:"createTime"`
}

// SysUserGroup associates a user with a group and a role within that group.
type SysUserGroup struct {
	bun.BaseModel `bun:"table:sys_user_group"`
	ID            int64     `bun:"id,pk,autoincrement" json:"id"`
	UserID        string    `bun:"user_id,notnull,type:varchar(64)" json:"userID"`
	GroupID       string    `bun:"group_id,notnull,type:varchar(64)" json:"groupID"`
	RoleID        string    `bun:"role_id,notnull,type:varchar(64)" json:"roleID"`
	CreateTime    time.Time `bun:"create_time,notnull" json:"createTime"`
}

// SysAccessKey stores an AK/SK credential bound to a specific group for SDK authentication.
type SysAccessKey struct {
	bun.BaseModel   `bun:"table:sys_access_key"`
	ID              string     `bun:"id,pk,notnull,type:varchar(64)" json:"id"`
	Name            string     `bun:"name,notnull,type:varchar(128)" json:"name"`
	AccessKey       string     `bun:"access_key,notnull,type:varchar(64)" json:"accessKey"`
	SecretKeyCipher string     `bun:"secret_key_cipher,notnull,type:varchar(512)" json:"-"`
	GroupID         string     `bun:"group_id,notnull,type:varchar(64)" json:"groupID"`
	ScopesJSON      string     `bun:"scopes_json,notnull,default:'',type:varchar(512)" json:"scopesJSON"`
	Status          int8       `bun:"status,notnull,default:1" json:"status"`
	ExpiresAt       *time.Time `bun:"expires_at" json:"expiresAt,omitempty"`
	LastUsedAt      *time.Time `bun:"last_used_at" json:"lastUsedAt,omitempty"`
	CreatedBy       string     `bun:"created_by,notnull,default:'',type:varchar(64)" json:"createdBy"`
	CreateTime      time.Time  `bun:"create_time,notnull" json:"createTime"`
	UpdateTime      time.Time  `bun:"update_time,notnull" json:"updateTime"`
}
