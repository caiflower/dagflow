import { create } from 'zustand';
import { authApi, type AuthConfig, type GroupItem, type Principal, type UserItem } from '../api/auth';
import { ACTIVE_GROUP_KEY, AUTH_TOKEN_KEY, ApiError } from '../api/client';

const MENU_ROUTE_ORDER: Array<{ key: string; path: string }> = [
  { key: 'flows', path: '/flows' },
  { key: 'executions', path: '/executions' },
  { key: 'monitor', path: '/monitor' },
  { key: 'nodes', path: '/nodes' },
  { key: 'protocols', path: '/protocols' },
  { key: 'env_vars', path: '/env-vars' },
];

export function getFirstAccessibleRoute(principal: Principal | null): string {
  if (!principal || principal.isSuperAdmin) {
    return '/flows';
  }
  const menus = principal.menus || [];
  if (menus.includes('*')) {
    return '/flows';
  }
  for (const item of MENU_ROUTE_ORDER) {
    if (menus.includes(item.key)) {
      return item.path;
    }
  }
  return '/no-access';
}

interface AuthState {
  initialized: boolean;
  configError: string;
  config: AuthConfig;
  token: string | null;
  user: UserItem | null;
  principal: Principal | null;
  groups: GroupItem[];
  activeGroupID: string;

  bootstrap: () => Promise<void>;
  refreshMe: () => Promise<void>;
  loginWithPassword: (username: string, password: string) => Promise<void>;
  completeSSO: (code: string, state: string, redirectUri: string) => Promise<void>;
  loginWithSSOHeader: () => Promise<void>;
  setActiveGroup: (groupID: string) => Promise<void>;
  logout: () => Promise<void>;
  clearSession: () => void;
}

const defaultConfig: AuthConfig = {
  authEnabled: false,
  ssoEnabled: false,
  availableMenus: ['flows', 'executions', 'monitor', 'nodes', 'protocols', 'env_vars'],
};

export const useAuthStore = create<AuthState>((set, get) => ({
  initialized: false,
  configError: '',
  config: defaultConfig,
  token: localStorage.getItem(AUTH_TOKEN_KEY),
  user: null,
  principal: null,
  groups: [],
  activeGroupID: localStorage.getItem(ACTIVE_GROUP_KEY) || '',

  bootstrap: async () => {
    set({ configError: '' });
    try {
      const cfg = await authApi.getConfig();
      if (!cfg.authEnabled) {
        set({
          initialized: true,
          configError: '',
          config: cfg,
          user: null,
          principal: null,
          groups: [],
        });
        return;
      }

      const token = localStorage.getItem(AUTH_TOKEN_KEY);
      if (!token) {
        set({ initialized: true, configError: '', config: cfg, token: null, user: null, principal: null, groups: [] });
        return;
      }

      const loadMe = async () => {
        const me = await authApi.me();
        const activeGroup = me.principal.activeGroupID || '';
        if (activeGroup) {
          localStorage.setItem(ACTIVE_GROUP_KEY, activeGroup);
        } else {
          localStorage.removeItem(ACTIVE_GROUP_KEY);
        }
        set({
          initialized: true,
          configError: '',
          config: cfg,
          token,
          user: me.user,
          principal: me.principal,
          groups: me.groups || [],
          activeGroupID: activeGroup,
        });
      };

      try {
        await loadMe();
      } catch (err) {
        // If a stale activeGroupID caused 403, clear it and retry once before invalidating the session.
        if (err instanceof ApiError && err.code === 403 && localStorage.getItem(ACTIVE_GROUP_KEY)) {
          localStorage.removeItem(ACTIVE_GROUP_KEY);
          try {
            await loadMe();
            return;
          } catch {
            // Fall through to clear session below.
          }
        }
        localStorage.removeItem(AUTH_TOKEN_KEY);
        localStorage.removeItem(ACTIVE_GROUP_KEY);
        set({
          initialized: true,
          configError: '',
          config: cfg,
          token: null,
          user: null,
          principal: null,
          groups: [],
          activeGroupID: '',
        });
      }
    } catch (err) {
      set({
        initialized: true,
        configError: err instanceof Error ? err.message : '无法连接到 DAGFlow 服务端，请检查服务状态后重试',
      });
    }
  },

  loginWithPassword: async (username, password) => {
    const res = await authApi.login(username, password);
    localStorage.setItem(AUTH_TOKEN_KEY, res.token);
    const activeGroup = res.principal.activeGroupID || '';
    if (activeGroup) {
      localStorage.setItem(ACTIVE_GROUP_KEY, activeGroup);
    } else {
      localStorage.removeItem(ACTIVE_GROUP_KEY);
    }
    set({
      token: res.token,
      user: res.user,
      principal: res.principal,
      groups: res.groups || [],
      activeGroupID: activeGroup,
    });
  },

  completeSSO: async (code, state, redirectUri) => {
    const res = await authApi.ssoCallback(code, state, redirectUri);
    localStorage.setItem(AUTH_TOKEN_KEY, res.token);
    const activeGroup = res.principal.activeGroupID || '';
    if (activeGroup) {
      localStorage.setItem(ACTIVE_GROUP_KEY, activeGroup);
    } else {
      localStorage.removeItem(ACTIVE_GROUP_KEY);
    }
    set({
      token: res.token,
      user: res.user,
      principal: res.principal,
      groups: res.groups || [],
      activeGroupID: activeGroup,
    });
  },

  loginWithSSOHeader: async () => {
    const res = await authApi.ssoHeaderLogin();
    localStorage.setItem(AUTH_TOKEN_KEY, res.token);
    const activeGroup = res.principal.activeGroupID || '';
    if (activeGroup) {
      localStorage.setItem(ACTIVE_GROUP_KEY, activeGroup);
    } else {
      localStorage.removeItem(ACTIVE_GROUP_KEY);
    }
    set({
      token: res.token,
      user: res.user,
      principal: res.principal,
      groups: res.groups || [],
      activeGroupID: activeGroup,
    });
  },

  refreshMe: async () => {
    if (!get().config.authEnabled || !get().token) return;
    try {
      const me = await authApi.me();
      const activeGroup = me.principal.activeGroupID || '';
      if (activeGroup) {
        localStorage.setItem(ACTIVE_GROUP_KEY, activeGroup);
      } else {
        localStorage.removeItem(ACTIVE_GROUP_KEY);
      }
      set({
        user: me.user,
        principal: me.principal,
        groups: me.groups || [],
        activeGroupID: activeGroup,
      });
    } catch {
      if (localStorage.getItem(ACTIVE_GROUP_KEY)) {
        localStorage.removeItem(ACTIVE_GROUP_KEY);
        const me = await authApi.me();
        set({
          user: me.user,
          principal: me.principal,
          groups: me.groups || [],
          activeGroupID: me.principal.activeGroupID || '',
        });
      }
    }
  },

  setActiveGroup: async (groupID) => {
    const prevGroupID = get().activeGroupID;
    if (groupID) {
      localStorage.setItem(ACTIVE_GROUP_KEY, groupID);
    } else {
      localStorage.removeItem(ACTIVE_GROUP_KEY);
    }
    set({ activeGroupID: groupID });
    if (get().config.authEnabled && get().token) {
      try {
        const me = await authApi.me();
        set({
          user: me.user,
          principal: me.principal,
          groups: me.groups || [],
          activeGroupID: me.principal.activeGroupID || '',
        });
      } catch (err) {
        // Rollback localStorage and store state if switching group fails.
        if (prevGroupID) {
          localStorage.setItem(ACTIVE_GROUP_KEY, prevGroupID);
        } else {
          localStorage.removeItem(ACTIVE_GROUP_KEY);
        }
        set({ activeGroupID: prevGroupID });
        throw err;
      }
    }
  },

  logout: async () => {
    try {
      await authApi.logout();
    } catch {
      // Ignore logout API errors when token is already expired.
    }
    localStorage.removeItem(AUTH_TOKEN_KEY);
    localStorage.removeItem(ACTIVE_GROUP_KEY);
    set({
      token: null,
      user: null,
      principal: null,
      groups: [],
      activeGroupID: '',
    });
  },

  clearSession: () => {
    localStorage.removeItem(AUTH_TOKEN_KEY);
    localStorage.removeItem(ACTIVE_GROUP_KEY);
    set({
      token: null,
      user: null,
      principal: null,
      groups: [],
      activeGroupID: '',
    });
  },
}));
