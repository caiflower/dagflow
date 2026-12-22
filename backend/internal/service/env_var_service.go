package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/tools"
	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
)

var (
	ErrEnvVarInvalidInput  = errors.New("invalid input")
	ErrEnvVarForbidden     = errors.New("forbidden")
	ErrEnvVarNotFound      = errors.New("env var not found")
	ErrEnvVarConflict      = errors.New("env var key already exists in group")
	ErrEnvVarMasterKeyNone = errors.New("env master key is not configured")

	errCodeEnvVarConflict = &e.ErrorCode{Code: http.StatusConflict, Type: "Conflict"}
)

var envVarKeyPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

// EnvVarView is the API-facing representation of a group env var with its secret value masked.
type EnvVarView struct {
	ID          string    `json:"id"`
	GroupID     string    `json:"groupID"`
	Key         string    `json:"key"`
	MaskedValue string    `json:"maskedValue"`
	HasValue    bool      `json:"hasValue"`
	Description string    `json:"description"`
	CreatedBy   string    `json:"createdBy"`
	CreateTime  time.Time `json:"createTime"`
	UpdateTime  time.Time `json:"updateTime"`
}

// CreateEnvVarReq holds parameters for creating a group-scoped encrypted env var.
type CreateEnvVarReq struct {
	GroupID     string `json:"groupID"`
	Key         string `json:"key"`
	Value       string `json:"value"`
	Description string `json:"description"`
}

// UpdateEnvVarReq holds parameters for updating an encrypted env var.
type UpdateEnvVarReq struct {
	Value       *string `json:"value,omitempty"`
	Description *string `json:"description,omitempty"`
}

// EnvVarService manages CRUD and runtime decryption of group-scoped encrypted env vars.
type EnvVarService struct {
	EnvVarDAO *dao.EnvVarDAO `autowired:""`
	masterKey string
}

// InitEnvVar registers EnvVarService in the global bean container.
func InitEnvVar() {
	bean.AddBean(&EnvVarService{})
}

// NewEnvVarService creates an EnvVarService backed by EnvVarDAO and an AES-256-GCM master key.
func NewEnvVarService(envDAO *dao.EnvVarDAO, masterKey string) *EnvVarService {
	return &EnvVarService{
		EnvVarDAO: envDAO,
		masterKey: strings.TrimSpace(masterKey),
	}
}

// SetMasterKey configures the AES-256-GCM master key used for encryption and decryption.
func (s *EnvVarService) SetMasterKey(masterKey string) {
	s.masterKey = strings.TrimSpace(masterKey)
}

func toEnvVarView(m model.GroupEnvVar) EnvVarView {
	return EnvVarView{
		ID:          m.ID,
		GroupID:     m.GroupID,
		Key:         m.Key,
		MaskedValue: "******",
		HasValue:    m.ValueCipher != "",
		Description: m.Description,
		CreatedBy:   m.CreatedBy,
		CreateTime:  m.CreateTime,
		UpdateTime:  m.UpdateTime,
	}
}

// List returns masked env vars visible to the caller's group scope.
func (s *EnvVarService) List(ctx context.Context, groupIDFilter, keyword string) ([]EnvVarView, error) {
	p := auth.PrincipalFromContext(ctx)
	var groupIDs []string
	if gid := strings.TrimSpace(groupIDFilter); gid != "" {
		if !p.CanAccessGroup(gid) {
			return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("cannot access group %s", gid), ErrEnvVarForbidden)
		}
		groupIDs = []string{gid}
	} else {
		groupIDs = p.FilterGroupIDs()
	}

	items, err := s.EnvVarDAO.List(ctx, groupIDs, keyword)
	if err != nil {
		return nil, err
	}
	views := make([]EnvVarView, 0, len(items))
	for _, item := range items {
		views = append(views, toEnvVarView(item))
	}
	return views, nil
}

// Create encrypts and persists a new group-scoped env var.
func (s *EnvVarService) Create(ctx context.Context, req *CreateEnvVarReq) (*EnvVarView, error) {
	if s.masterKey == "" {
		return nil, e.NewApiError(e.InvalidArgument, ErrEnvVarMasterKeyNone.Error(), ErrEnvVarMasterKeyNone)
	}
	key := strings.TrimSpace(req.Key)
	if !envVarKeyPattern.MatchString(key) {
		return nil, e.NewApiError(e.InvalidArgument, "key must match ^[A-Za-z_][A-Za-z0-9_]{0,127}$", ErrEnvVarInvalidInput)
	}
	if req.Value == "" {
		return nil, e.NewApiError(e.InvalidArgument, "value is required", ErrEnvVarInvalidInput)
	}

	p := auth.PrincipalFromContext(ctx)
	groupID := strings.TrimSpace(req.GroupID)
	if groupID == "" {
		groupID = p.EffectiveGroupID()
	}
	if groupID == "" || !p.CanAccessGroup(groupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("cannot write to group %q", groupID), ErrEnvVarForbidden)
	}

	if existing, err := s.EnvVarDAO.GetByGroupAndKey(ctx, groupID, key); err == nil && existing != nil {
		return nil, e.NewApiError(errCodeEnvVarConflict, fmt.Sprintf("env var key %q already exists in group", key), ErrEnvVarConflict)
	} else if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}

	cipherText, err := auth.EncryptSecret(s.masterKey, req.Value)
	if err != nil {
		return nil, fmt.Errorf("encrypt env var: %w", err)
	}

	createdBy := ""
	if p != nil {
		createdBy = p.UserID
	}
	now := time.Now()
	item := &model.GroupEnvVar{
		ID:          tools.GenerateId("env"),
		GroupID:     groupID,
		Key:         key,
		ValueCipher: cipherText,
		Description: strings.TrimSpace(req.Description),
		CreatedBy:   createdBy,
		CreateTime:  now,
		UpdateTime:  now,
	}
	if err := s.EnvVarDAO.Create(ctx, item); err != nil {
		if isUniqueConstraintError(err) {
			return nil, e.NewApiError(errCodeEnvVarConflict, fmt.Sprintf("env var key %q already exists in group", key), ErrEnvVarConflict)
		}
		return nil, err
	}
	v := toEnvVarView(*item)
	return &v, nil
}

// Update modifies description and optionally rotates the encrypted value of an env var.
func (s *EnvVarService) Update(ctx context.Context, id string, req *UpdateEnvVarReq) (*EnvVarView, error) {
	item, err := s.EnvVarDAO.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, e.NewApiError(e.NotFound, ErrEnvVarNotFound.Error(), ErrEnvVarNotFound)
		}
		return nil, err
	}

	p := auth.PrincipalFromContext(ctx)
	if !p.CanAccessGroup(item.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("cannot modify env var in group %s", item.GroupID), ErrEnvVarForbidden)
	}

	if req.Description != nil {
		item.Description = strings.TrimSpace(*req.Description)
	}
	if req.Value != nil && *req.Value != "" {
		if s.masterKey == "" {
			return nil, e.NewApiError(e.InvalidArgument, ErrEnvVarMasterKeyNone.Error(), ErrEnvVarMasterKeyNone)
		}
		cipherText, err := auth.EncryptSecret(s.masterKey, *req.Value)
		if err != nil {
			return nil, fmt.Errorf("encrypt env var: %w", err)
		}
		item.ValueCipher = cipherText
	}

	if err := s.EnvVarDAO.Update(ctx, item); err != nil {
		return nil, err
	}
	v := toEnvVarView(*item)
	return &v, nil
}

// Delete removes a group-scoped env var after checking group access.
func (s *EnvVarService) Delete(ctx context.Context, id string) error {
	item, err := s.EnvVarDAO.GetByID(ctx, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return e.NewApiError(e.NotFound, ErrEnvVarNotFound.Error(), ErrEnvVarNotFound)
		}
		return err
	}
	p := auth.PrincipalFromContext(ctx)
	if !p.CanAccessGroup(item.GroupID) {
		return e.NewApiError(e.Forbidden, fmt.Sprintf("cannot delete env var in group %s", item.GroupID), ErrEnvVarForbidden)
	}
	return s.EnvVarDAO.Delete(ctx, id)
}

// Resolve fetches and decrypts the requested keys within groupID for script runtime injection.
func (s *EnvVarService) Resolve(ctx context.Context, groupID string, keys []string) (map[string]string, error) {
	if len(keys) == 0 {
		return map[string]string{}, nil
	}
	if s.masterKey == "" {
		return nil, ErrEnvVarMasterKeyNone
	}
	if strings.TrimSpace(groupID) == "" {
		groupID = model.DefaultGroupID
	}

	uniqueKeys := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		uniqueKeys = append(uniqueKeys, k)
	}
	if len(uniqueKeys) == 0 {
		return map[string]string{}, nil
	}

	rows, err := s.EnvVarDAO.GetByGroupAndKeys(ctx, groupID, uniqueKeys)
	if err != nil {
		return nil, fmt.Errorf("query group env vars: %w", err)
	}
	byKey := make(map[string]model.GroupEnvVar, len(rows))
	for _, r := range rows {
		byKey[r.Key] = r
	}

	resolved := make(map[string]string, len(uniqueKeys))
	for _, k := range uniqueKeys {
		row, ok := byKey[k]
		if !ok {
			return nil, fmt.Errorf("env var %q not found in group %q", k, groupID)
		}
		plain, err := auth.DecryptSecret(s.masterKey, row.ValueCipher)
		if err != nil {
			return nil, fmt.Errorf("decrypt env var %q: %w", k, err)
		}
		resolved[k] = plain
	}
	return resolved, nil
}

func isUniqueConstraintError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unique constraint") ||
		strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "unique failed")
}
