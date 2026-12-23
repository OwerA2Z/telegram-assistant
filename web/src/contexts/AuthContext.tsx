import { createContext, useContext, useState, useCallback, type ReactNode } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import api from "../api/client";

interface AuthState {
  token: string | null;
  username: string | null;
  isDefaultPasswordHint: boolean;
}

interface AuthMeResponse {
  id: number;
  username: string;
  is_active: boolean;
  is_default_password: boolean;
}

interface AuthContextType {
  token: string | null;
  username: string | null;
  isDefaultPassword: boolean;
  login: (username: string, password: string) => Promise<void>;
  logout: () => void;
  refreshMe: () => Promise<void>;
  isAuthenticated: boolean;
}

const AuthContext = createContext<AuthContextType | null>(null);

export function AuthProvider({ children }: { children: ReactNode }) {
  const queryClient = useQueryClient();
  const [state, setState] = useState<AuthState>(() => {
    const token = localStorage.getItem("token");
    const username = localStorage.getItem("username");
    return { token, username, isDefaultPasswordHint: false };
  });

  const { data: meData } = useQuery({
    queryKey: ["auth", "me"],
    queryFn: async () => {
      const res = await api.get("/api/auth/me");
      return res.data.data as AuthMeResponse;
    },
    enabled: Boolean(state.token),
    staleTime: 30_000,
    retry: false,
  });

  const login = useCallback(
    async (username: string, password: string) => {
      const res = await api.post("/api/auth/login", { username, password });
      const {
        token,
        username: uname,
        is_default_password: isDefaultPassword = false,
      } = res.data.data;
      // CR-03：切换/新登录前取消所有在途请求并彻底清空 React Query 缓存，杜绝跨管理员缓存串号
      await queryClient.cancelQueries();
      queryClient.clear();
      localStorage.setItem("token", token);
      localStorage.setItem("username", uname);
      setState({
        token,
        username: uname,
        isDefaultPasswordHint: Boolean(isDefaultPassword),
      });
    },
    [queryClient],
  );

  const logout = useCallback(() => {
    localStorage.removeItem("token");
    localStorage.removeItem("username");
    setState({ token: null, username: null, isDefaultPasswordHint: false });
    // CR-03：退出登录立即取消所有在途请求并清空全部私有缓存
    void queryClient.cancelQueries();
    queryClient.clear();
  }, [queryClient]);

  const refreshMe = useCallback(async () => {
    await queryClient.invalidateQueries({ queryKey: ["auth", "me"] });
  }, [queryClient]);

  const isDefaultPassword = Boolean(
    state.token &&
      (meData ? meData.is_default_password : state.isDefaultPasswordHint),
  );

  return (
    <AuthContext.Provider
      value={{
        token: state.token,
        username: meData?.username ?? state.username,
        isDefaultPassword,
        login,
        logout,
        refreshMe,
        isAuthenticated: !!state.token,
      }}
    >
      {children}
    </AuthContext.Provider>
  );
}

export function useAuth() {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error("useAuth must be used within AuthProvider");
  return ctx;
}
