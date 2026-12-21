package dao

import (
	"context"
	"errors"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/uptrace/bun"
)

// ErrRoleInUse is returned when attempting to delete a role still referenced by user memberships.
var ErrRoleInUse = errors.New("role is still assigned to user memberships")

// AuthTableNames configures physical SQL table names for auth tables.
type AuthTableNames struct {
	SysUser      string
	SysGroup     string
	SysRole      string
	SysRoleMenu  string
	SysUserGroup string
	SysAccessKey string
}

// Normalized populates empty table names with their default names.
func (t AuthTableNames) Normalized() AuthTableNames {
	res := t
	if res.SysUser == "" {
		res.SysUser = "sys_user"
	}
	if res.SysGroup == "" {
		res.SysGroup = "sys_group"
	}
	if res.SysRole == "" {
		res.SysRole = "sys_role"
	}
	if res.SysRoleMenu == "" {
		res.SysRoleMenu = "sys_role_menu"
	}
	if res.SysUserGroup == "" {
		res.SysUserGroup = "sys_user_group"
	}
	if res.SysAccessKey == "" {
		res.SysAccessKey = "sys_access_key"
	}
	return res
}

// AuthDAO manages persistence for users, groups, roles, role menus, memberships, and access keys.
type AuthDAO struct {
	DB     *dbv1.Client `autowired:"dagflow"`
	tables AuthTableNames
}

// NewAuthDAO creates an AuthDAO bound to the given DB client and physical table names.
func NewAuthDAO(db *dbv1.Client, tables AuthTableNames) *AuthDAO {
	return &AuthDAO{DB: db, tables: tables.Normalized()}
}

// InitAuthWithTables registers AuthDAO in the global bean container using custom table names.
func InitAuthWithTables(tables AuthTableNames) {
	bean.AddBean(&AuthDAO{tables: tables.Normalized()})
}

func (d *AuthDAO) tbl() AuthTableNames {
	return d.tables.Normalized()
}

// --- SysUser ---

// GetUserByID queries a user by ID.
func (d *AuthDAO) GetUserByID(ctx context.Context, id string) (*model.SysUser, error) {
	u := &model.SysUser{}
	err := d.DB.GetDB().NewSelect().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Where("id = ?", id).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// GetUserByUsername queries a user by unique username.
func (d *AuthDAO) GetUserByUsername(ctx context.Context, username string) (*model.SysUser, error) {
	u := &model.SysUser{}
	err := d.DB.GetDB().NewSelect().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Where("username = ?", username).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// GetUserBySSO queries a user by external SSO provider and subject.
func (d *AuthDAO) GetUserBySSO(ctx context.Context, provider, subject string) (*model.SysUser, error) {
	u := &model.SysUser{}
	err := d.DB.GetDB().NewSelect().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Where("sso_provider = ? AND sso_subject = ?", provider, subject).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// GetLocalAdmin queries the sole initialized local super admin account.
func (d *AuthDAO) GetLocalAdmin(ctx context.Context) (*model.SysUser, error) {
	u := &model.SysUser{}
	err := d.DB.GetDB().NewSelect().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Where("auth_type = ? AND is_super_admin = 1", model.AuthTypeLocal).
		Limit(1).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return u, nil
}

// ListUsers returns all users ordered by create_time descending.
func (d *AuthDAO) ListUsers(ctx context.Context) ([]model.SysUser, error) {
	var users []model.SysUser
	err := d.DB.GetDB().NewSelect().
		Model(&users).
		ModelTableExpr(d.tbl().SysUser).
		Order("create_time DESC").
		Scan(ctx)
	return users, err
}

// InsertUser inserts a new user record.
func (d *AuthDAO) InsertUser(ctx context.Context, u *model.SysUser) error {
	_, err := d.DB.GetDB().NewInsert().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Exec(ctx)
	return err
}

// UpdateUser updates mutable user profile/status fields.
func (d *AuthDAO) UpdateUser(ctx context.Context, u *model.SysUser) error {
	u.UpdateTime = time.Now()
	_, err := d.DB.GetDB().NewUpdate().
		Model(u).
		ModelTableExpr(d.tbl().SysUser).
		Column("display_name", "email", "status", "last_login_at", "update_time").
		Where("id = ?", u.ID).
		Exec(ctx)
	return err
}

// UpdateUserPassword updates a local admin's password hash.
func (d *AuthDAO) UpdateUserPassword(ctx context.Context, userID, passwordHash string) error {
	_, err := d.DB.GetDB().NewUpdate().
		Model((*model.SysUser)(nil)).
		ModelTableExpr(d.tbl().SysUser).
		Set("password_hash = ?", passwordHash).
		Set("update_time = ?", time.Now()).
		Where("id = ?", userID).
		Exec(ctx)
	return err
}

// --- SysGroup ---

// GetGroupByID queries a group by ID.
func (d *AuthDAO) GetGroupByID(ctx context.Context, id string) (*model.SysGroup, error) {
	g := &model.SysGroup{}
	err := d.DB.GetDB().NewSelect().
		Model(g).
		ModelTableExpr(d.tbl().SysGroup).
		Where("id = ?", id).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return g, nil
}

// GetGroupByCode queries a group by unique code.
func (d *AuthDAO) GetGroupByCode(ctx context.Context, code string) (*model.SysGroup, error) {
	g := &model.SysGroup{}
	err := d.DB.GetDB().NewSelect().
		Model(g).
		ModelTableExpr(d.tbl().SysGroup).
		Where("code = ?", code).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return g, nil
}

// ListGroups returns all groups ordered by create_time ascending.
func (d *AuthDAO) ListGroups(ctx context.Context) ([]model.SysGroup, error) {
	var groups []model.SysGroup
	err := d.DB.GetDB().NewSelect().
		Model(&groups).
		ModelTableExpr(d.tbl().SysGroup).
		Order("create_time ASC").
		Scan(ctx)
	return groups, err
}

// ListGroupsByIDs returns groups matching the given IDs.
func (d *AuthDAO) ListGroupsByIDs(ctx context.Context, ids []string) ([]model.SysGroup, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var groups []model.SysGroup
	err := d.DB.GetDB().NewSelect().
		Model(&groups).
		ModelTableExpr(d.tbl().SysGroup).
		Where("id IN (?)", bun.In(ids)).
		Order("create_time ASC").
		Scan(ctx)
	return groups, err
}

// InsertGroup inserts a new group.
func (d *AuthDAO) InsertGroup(ctx context.Context, g *model.SysGroup) error {
	_, err := d.DB.GetDB().NewInsert().
		Model(g).
		ModelTableExpr(d.tbl().SysGroup).
		Exec(ctx)
	return err
}

// UpdateGroup updates a group's name, description, and status.
func (d *AuthDAO) UpdateGroup(ctx context.Context, g *model.SysGroup) error {
	g.UpdateTime = time.Now()
	_, err := d.DB.GetDB().NewUpdate().
		Model(g).
		ModelTableExpr(d.tbl().SysGroup).
		Column("name", "description", "status", "update_time").
		Where("id = ?", g.ID).
		Exec(ctx)
	return err
}

// DeleteGroup deletes a group along with its private roles, role menus, memberships, and bound access keys.
func (d *AuthDAO) DeleteGroup(ctx context.Context, groupID string) error {
	return d.DB.GetDB().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		var groupRoles []model.SysRole
		if err := tx.NewSelect().Model(&groupRoles).ModelTableExpr(d.tbl().SysRole).Where("group_id = ?", groupID).Scan(ctx); err != nil {
			return err
		}
		if len(groupRoles) > 0 {
			roleIDs := make([]string, 0, len(groupRoles))
			for _, r := range groupRoles {
				roleIDs = append(roleIDs, r.ID)
			}
			if _, err := tx.NewDelete().Model((*model.SysRoleMenu)(nil)).ModelTableExpr(d.tbl().SysRoleMenu).Where("role_id IN (?)", bun.In(roleIDs)).Exec(ctx); err != nil {
				return err
			}
			if _, err := tx.NewDelete().Model((*model.SysRole)(nil)).ModelTableExpr(d.tbl().SysRole).Where("id IN (?)", bun.In(roleIDs)).Exec(ctx); err != nil {
				return err
			}
		}
		if _, err := tx.NewDelete().Model((*model.SysUserGroup)(nil)).ModelTableExpr(d.tbl().SysUserGroup).Where("group_id = ?", groupID).Exec(ctx); err != nil {
			return err
		}
		if _, err := tx.NewDelete().Model((*model.SysAccessKey)(nil)).ModelTableExpr(d.tbl().SysAccessKey).Where("group_id = ?", groupID).Exec(ctx); err != nil {
			return err
		}
		if _, err := tx.NewDelete().Model((*model.SysGroup)(nil)).ModelTableExpr(d.tbl().SysGroup).Where("id = ?", groupID).Exec(ctx); err != nil {
			return err
		}
		return nil
	})
}

// --- SysRole & SysRoleMenu ---

// GetRoleByID queries a role by ID.
func (d *AuthDAO) GetRoleByID(ctx context.Context, id string) (*model.SysRole, error) {
	r := &model.SysRole{}
	err := d.DB.GetDB().NewSelect().
		Model(r).
		ModelTableExpr(d.tbl().SysRole).
		Where("id = ?", id).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// GetRoleByGroupAndCode queries a role by (group_id, code).
func (d *AuthDAO) GetRoleByGroupAndCode(ctx context.Context, groupID, code string) (*model.SysRole, error) {
	r := &model.SysRole{}
	err := d.DB.GetDB().NewSelect().
		Model(r).
		ModelTableExpr(d.tbl().SysRole).
		Where("group_id = ? AND code = ?", groupID, code).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// ListRoles returns all roles, optionally filtered to global roles plus those belonging to groupID.
func (d *AuthDAO) ListRoles(ctx context.Context, groupID string) ([]model.SysRole, error) {
	var roles []model.SysRole
	q := d.DB.GetDB().NewSelect().
		Model(&roles).
		ModelTableExpr(d.tbl().SysRole).
		Order("is_builtin DESC", "group_id ASC", "create_time ASC")
	if groupID != "" {
		q = q.Where("group_id = '' OR group_id = ?", groupID)
	}
	err := q.Scan(ctx)
	return roles, err
}

// InsertRole inserts a new role.
func (d *AuthDAO) InsertRole(ctx context.Context, r *model.SysRole) error {
	_, err := d.DB.GetDB().NewInsert().
		Model(r).
		ModelTableExpr(d.tbl().SysRole).
		Exec(ctx)
	return err
}

// UpdateRole updates a role's name, description, and status.
func (d *AuthDAO) UpdateRole(ctx context.Context, r *model.SysRole) error {
	r.UpdateTime = time.Now()
	_, err := d.DB.GetDB().NewUpdate().
		Model(r).
		ModelTableExpr(d.tbl().SysRole).
		Column("name", "description", "status", "update_time").
		Where("id = ?", r.ID).
		Exec(ctx)
	return err
}

// DeleteRole deletes a role and its menu mappings inside a transaction, failing with ErrRoleInUse if referenced.
func (d *AuthDAO) DeleteRole(ctx context.Context, roleID string) error {
	return d.DB.GetDB().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		count, err := tx.NewSelect().
			Model((*model.SysUserGroup)(nil)).
			ModelTableExpr(d.tbl().SysUserGroup).
			Where("role_id = ?", roleID).
			Count(ctx)
		if err != nil {
			return err
		}
		if count > 0 {
			return ErrRoleInUse
		}
		if _, err := tx.NewDelete().Model((*model.SysRoleMenu)(nil)).ModelTableExpr(d.tbl().SysRoleMenu).Where("role_id = ?", roleID).Exec(ctx); err != nil {
			return err
		}
		if _, err := tx.NewDelete().Model((*model.SysRole)(nil)).ModelTableExpr(d.tbl().SysRole).Where("id = ?", roleID).Exec(ctx); err != nil {
			return err
		}
		return nil
	})
}

// CountUsersByRole returns how many user-group memberships currently reference roleID.
func (d *AuthDAO) CountUsersByRole(ctx context.Context, roleID string) (int, error) {
	return d.DB.GetDB().NewSelect().
		Model((*model.SysUserGroup)(nil)).
		ModelTableExpr(d.tbl().SysUserGroup).
		Where("role_id = ?", roleID).
		Count(ctx)
}

// ListRoleMenus returns menu keys assigned to roleID.
func (d *AuthDAO) ListRoleMenus(ctx context.Context, roleID string) ([]string, error) {
	var rows []model.SysRoleMenu
	err := d.DB.GetDB().NewSelect().
		Model(&rows).
		ModelTableExpr(d.tbl().SysRoleMenu).
		Where("role_id = ?", roleID).
		Order("menu_key ASC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	menus := make([]string, 0, len(rows))
	for _, r := range rows {
		menus = append(menus, r.MenuKey)
	}
	return menus, nil
}

// ListMenusForRoles returns a map of roleID -> []menuKey for the specified roles.
func (d *AuthDAO) ListMenusForRoles(ctx context.Context, roleIDs []string) (map[string][]string, error) {
	result := make(map[string][]string, len(roleIDs))
	if len(roleIDs) == 0 {
		return result, nil
	}
	var rows []model.SysRoleMenu
	err := d.DB.GetDB().NewSelect().
		Model(&rows).
		ModelTableExpr(d.tbl().SysRoleMenu).
		Where("role_id IN (?)", bun.In(roleIDs)).
		Order("menu_key ASC").
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		result[r.RoleID] = append(result[r.RoleID], r.MenuKey)
	}
	return result, nil
}

// ReplaceRoleMenus replaces all menu keys assigned to a role inside a transaction.
func (d *AuthDAO) ReplaceRoleMenus(ctx context.Context, roleID string, menuKeys []string) error {
	return d.DB.GetDB().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.NewDelete().
			Model((*model.SysRoleMenu)(nil)).
			ModelTableExpr(d.tbl().SysRoleMenu).
			Where("role_id = ?", roleID).
			Exec(ctx); err != nil {
			return err
		}
		if len(menuKeys) == 0 {
			return nil
		}
		now := time.Now()
		seen := make(map[string]struct{}, len(menuKeys))
		rows := make([]model.SysRoleMenu, 0, len(menuKeys))
		for _, k := range menuKeys {
			if k == "" {
				continue
			}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			rows = append(rows, model.SysRoleMenu{
				RoleID:     roleID,
				MenuKey:    k,
				CreateTime: now,
			})
		}
		if len(rows) == 0 {
			return nil
		}
		_, err := tx.NewInsert().Model(&rows).ModelTableExpr(d.tbl().SysRoleMenu).Exec(ctx)
		return err
	})
}

// --- SysUserGroup ---

// ListUserGroups returns all group-role memberships for a given user.
func (d *AuthDAO) ListUserGroups(ctx context.Context, userID string) ([]model.SysUserGroup, error) {
	var rows []model.SysUserGroup
	err := d.DB.GetDB().NewSelect().
		Model(&rows).
		ModelTableExpr(d.tbl().SysUserGroup).
		Where("user_id = ?", userID).
		Order("id ASC").
		Scan(ctx)
	return rows, err
}

// ReplaceUserGroups replaces all group-role assignments for a user inside a transaction.
func (d *AuthDAO) ReplaceUserGroups(ctx context.Context, userID string, memberships []model.SysUserGroup) error {
	return d.DB.GetDB().RunInTx(ctx, nil, func(ctx context.Context, tx bun.Tx) error {
		if _, err := tx.NewDelete().
			Model((*model.SysUserGroup)(nil)).
			ModelTableExpr(d.tbl().SysUserGroup).
			Where("user_id = ?", userID).
			Exec(ctx); err != nil {
			return err
		}
		if len(memberships) == 0 {
			return nil
		}
		now := time.Now()
		seen := make(map[string]struct{}, len(memberships))
		rows := make([]model.SysUserGroup, 0, len(memberships))
		for _, m := range memberships {
			if m.GroupID == "" || m.RoleID == "" {
				continue
			}
			if _, ok := seen[m.GroupID]; ok {
				continue
			}
			seen[m.GroupID] = struct{}{}
			rows = append(rows, model.SysUserGroup{
				UserID:     userID,
				GroupID:    m.GroupID,
				RoleID:     m.RoleID,
				CreateTime: now,
			})
		}
		if len(rows) == 0 {
			return nil
		}
		_, err := tx.NewInsert().Model(&rows).ModelTableExpr(d.tbl().SysUserGroup).Exec(ctx)
		return err
	})
}

// --- SysAccessKey ---

// GetAccessKeyByID queries an access key record by ID.
func (d *AuthDAO) GetAccessKeyByID(ctx context.Context, id string) (*model.SysAccessKey, error) {
	ak := &model.SysAccessKey{}
	err := d.DB.GetDB().NewSelect().
		Model(ak).
		ModelTableExpr(d.tbl().SysAccessKey).
		Where("id = ?", id).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return ak, nil
}

// GetAccessKeyByAK queries an access key record by its public AccessKey string.
func (d *AuthDAO) GetAccessKeyByAK(ctx context.Context, accessKey string) (*model.SysAccessKey, error) {
	ak := &model.SysAccessKey{}
	err := d.DB.GetDB().NewSelect().
		Model(ak).
		ModelTableExpr(d.tbl().SysAccessKey).
		Where("access_key = ?", accessKey).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return ak, nil
}

// ListAccessKeys returns access keys optionally filtered by groupID.
func (d *AuthDAO) ListAccessKeys(ctx context.Context, groupID string) ([]model.SysAccessKey, error) {
	var rows []model.SysAccessKey
	q := d.DB.GetDB().NewSelect().
		Model(&rows).
		ModelTableExpr(d.tbl().SysAccessKey).
		Order("create_time DESC")
	if groupID != "" {
		q = q.Where("group_id = ?", groupID)
	}
	err := q.Scan(ctx)
	return rows, err
}

// InsertAccessKey inserts a new access key record.
func (d *AuthDAO) InsertAccessKey(ctx context.Context, ak *model.SysAccessKey) error {
	_, err := d.DB.GetDB().NewInsert().
		Model(ak).
		ModelTableExpr(d.tbl().SysAccessKey).
		Exec(ctx)
	return err
}

// UpdateAccessKeyStatus enables or disables an access key.
func (d *AuthDAO) UpdateAccessKeyStatus(ctx context.Context, id string, status int8) error {
	_, err := d.DB.GetDB().NewUpdate().
		Model((*model.SysAccessKey)(nil)).
		ModelTableExpr(d.tbl().SysAccessKey).
		Set("status = ?", status).
		Set("update_time = ?", time.Now()).
		Where("id = ?", id).
		Exec(ctx)
	return err
}

// TouchAccessKeyLastUsed records the latest usage timestamp for an access key.
func (d *AuthDAO) TouchAccessKeyLastUsed(ctx context.Context, id string, at time.Time) error {
	_, err := d.DB.GetDB().NewUpdate().
		Model((*model.SysAccessKey)(nil)).
		ModelTableExpr(d.tbl().SysAccessKey).
		Set("last_used_at = ?", at).
		Where("id = ?", id).
		Exec(ctx)
	return err
}

// DeleteAccessKey permanently deletes an access key record.
func (d *AuthDAO) DeleteAccessKey(ctx context.Context, id string) error {
	_, err := d.DB.GetDB().NewDelete().
		Model((*model.SysAccessKey)(nil)).
		ModelTableExpr(d.tbl().SysAccessKey).
		Where("id = ?", id).
		Exec(ctx)
	return err
}
