import api from './client';

export interface AuthConfig {
  authEnabled: boolean;
  ssoEnabled: boolean;
  ssoProvider?: string;
  ssoDisplayName?: string;
  ssoHeaderMode?: boolean;
  availableMenus: string[];
}

export interface GroupItem {
  id: string;
  code: string;
  name: string;
  description: string;
  status: number;
  createTime: string;
  updateTime: string;
}

export interface RoleItem {
  id: string;
  groupID: string;
  code: string;
  name: string;
  description: string;
  isBuiltin: number;
  status: number;
  menus: string[];
  createTime: string;
  updateTime: string;
}

export interface UserGroupAssignment {
  groupID: string;
  groupCode?: string;
  groupName?: string;
  roleID: string;
  roleName?: string;
}

export interface UserItem {
  id: string;
  username: string;
  displayName: string;
  email: string;
  authType: 'local' | 'sso';
  ssoProvider?: string;
  isSuperAdmin: number;
  status: number;
  lastLoginAt?: string;
  createTime: string;
  groups: UserGroupAssignment[];
}

export interface Principal {
  kind: string;
  userID?: string;
  username?: string;
  displayName?: string;
  isSuperAdmin: boolean;
  groupIDs?: string[];
  activeGroupID?: string;
  menus?: string[];
}

export interface LoginResponse {
  token: string;
  expiresAt: string;
  user: UserItem;
  principal: Principal;
  groups: GroupItem[];
}

export interface AccessKeyItem {
  id: string;
  name: string;
  accessKey: string;
  groupID: string;
  scopes: string[];
  status: number;
  expiresAt?: string;
  lastUsedAt?: string;
  createdBy: string;
  createTime: string;
  updateTime: string;
}

export interface CreateAccessKeyResponse extends AccessKeyItem {
  secretKey: string;
}

export const authApi = {
  getConfig: () =>
    api.get<{ data: AuthConfig }>('/auth/config').then((r) => r.data.data),

  login: (username: string, password: string) =>
    api.post<{ data: LoginResponse }>('/auth/login', { username, password }).then((r) => r.data.data),

  logout: () =>
    api.post('/auth/logout').then(() => undefined),

  me: () =>
    api.get<{ data: { user: UserItem; principal: Principal; groups: GroupItem[] } }>('/auth/me').then((r) => r.data.data),

  ssoStart: (redirectUri: string) =>
    api.get<{ data: { authUrl: string; state: string } }>('/auth/sso/start', { params: { redirect_uri: redirectUri } }).then((r) => r.data.data),

  ssoCallback: (code: string, state: string, redirectUri: string) =>
    api.post<{ data: LoginResponse }>('/auth/sso/callback', { code, state, redirectUri }).then((r) => r.data.data),

  ssoHeaderLogin: () =>
    api.post<{ data: LoginResponse }>('/auth/sso/header').then((r) => r.data.data),

  listGroups: () =>
    api.get<{ data: { items: GroupItem[] } }>('/auth/groups').then((r) => r.data.data.items || []),

  createGroup: (payload: { code: string; name: string; description: string }) =>
    api.post<{ data: GroupItem }>('/auth/groups', payload).then((r) => r.data.data),

  updateGroup: (id: string, payload: { name?: string; description?: string; status?: number }) =>
    api.put<{ data: GroupItem }>(`/auth/groups/${id}`, payload).then((r) => r.data.data),

  deleteGroup: (id: string) =>
    api.delete(`/auth/groups/${id}`).then(() => undefined),

  listRoles: (groupId?: string) =>
    api.get<{ data: { items: RoleItem[] } }>('/auth/roles', { params: groupId ? { group_id: groupId } : {} }).then((r) => r.data.data.items || []),

  createRole: (payload: { groupID: string; code: string; name: string; description: string; menus: string[] }) =>
    api.post<{ data: RoleItem }>('/auth/roles', payload).then((r) => r.data.data),

  updateRole: (id: string, payload: { name?: string; description?: string; status?: number; menus?: string[] }) =>
    api.put<{ data: RoleItem }>(`/auth/roles/${id}`, payload).then((r) => r.data.data),

  deleteRole: (id: string) =>
    api.delete(`/auth/roles/${id}`).then(() => undefined),

  listUsers: () =>
    api.get<{ data: { items: UserItem[] } }>('/auth/users').then((r) => r.data.data.items || []),

  updateUserStatus: (id: string, status: number) =>
    api.put(`/auth/users/${id}/status`, { status }).then(() => undefined),

  setUserGroups: (id: string, groups: UserGroupAssignment[]) =>
    api.put(`/auth/users/${id}/groups`, { groups }).then(() => undefined),

  listAccessKeys: (groupId?: string) =>
    api.get<{ data: { items: AccessKeyItem[] } }>('/auth/access-keys', { params: groupId ? { group_id: groupId } : {} }).then((r) => r.data.data.items || []),

  createAccessKey: (payload: { name: string; groupID: string; scopes?: string[]; expiresAt?: string | null }) =>
    api.post<{ data: CreateAccessKeyResponse }>('/auth/access-keys', payload).then((r) => r.data.data),

  updateAccessKeyStatus: (id: string, status: number) =>
    api.put(`/auth/access-keys/${id}/status`, { status }).then(() => undefined),

  deleteAccessKey: (id: string) =>
    api.delete(`/auth/access-keys/${id}`).then(() => undefined),
};
