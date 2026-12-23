import { BrowserRouter, Routes, Route, Navigate } from "react-router-dom";
import { ConfigProvider } from "antd";
import zhCN from "antd/locale/zh_CN";
import { AuthProvider, useAuth } from "./contexts/AuthContext";
import { AppLayout } from "./components/AppLayout";
import { Dashboard } from "./pages/Dashboard";
import { Accounts } from "./pages/Accounts";
import { Groups } from "./pages/Groups";
import { Tasks } from "./pages/Tasks";
import { TaskSets } from "./pages/TaskSets";
import { Playbooks } from "./pages/Playbooks";
import { Logs } from "./pages/Logs";
import { Login } from "./pages/Login";
import { AdminUsers } from "./pages/AdminUsers";
import { TaskQueue } from "./pages/TaskQueue";
import { SystemSettings } from "./pages/SystemSettings";

function ProtectedRoute({ children }: { children: React.ReactNode }) {
  const { isAuthenticated } = useAuth();
  if (!isAuthenticated) {
    return <Navigate to="/login" replace />;
  }
  return <>{children}</>;
}

function AppRoutes() {
  const { isAuthenticated } = useAuth();

  return (
    <Routes>
      <Route
        path="/login"
        element={isAuthenticated ? <Navigate to="/dashboard" replace /> : <Login />}
      />
      <Route
        element={
          <ProtectedRoute>
            <AppLayout />
          </ProtectedRoute>
        }
      >
        <Route path="/" element={<Navigate to="/dashboard" replace />} />
        <Route path="/dashboard" element={<Dashboard />} />
        <Route path="/accounts" element={<Accounts />} />
        <Route path="/groups" element={<Groups />} />
        <Route path="/tasks" element={<Tasks />} />
        <Route path="/task-sets" element={<TaskSets />} />
        <Route path="/playbooks" element={<Playbooks />} />
        <Route path="/task-queue" element={<TaskQueue />} />
        <Route path="/logs" element={<Logs />} />
        <Route path="/admin-users" element={<AdminUsers />} />
        <Route path="/system-settings" element={<SystemSettings />} />
      </Route>
      <Route path="*" element={<Navigate to="/dashboard" replace />} />
    </Routes>
  );
}

export function App() {
  return (
    <ConfigProvider
      locale={zhCN}
      theme={{
        token: {
          colorPrimary: "#2563eb",
          colorBgLayout: "#f5f7fa",
          borderRadius: 8,
          fontFamily:
            '-apple-system, BlinkMacSystemFont, "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", "Segoe UI", Roboto, sans-serif',
        },
        components: {
          Layout: {
            siderBg: "#0f172a",
            triggerBg: "#1e293b",
            headerBg: "#ffffff",
            bodyBg: "#f5f7fa",
          },
          Menu: {
            darkItemBg: "#0f172a",
            darkSubMenuItemBg: "#0f172a",
            darkItemSelectedBg: "#2563eb",
            darkItemHoverBg: "rgba(148, 163, 184, 0.14)",
            darkItemColor: "#cbd5e1",
            darkItemSelectedColor: "#ffffff",
          },
          Card: {
            borderRadiusLG: 12,
          },
          Table: {
            headerBg: "#f8fafc",
            headerColor: "#475569",
            borderColor: "#e2e8f0",
          },
        },
      }}
    >
      <BrowserRouter>
        <AuthProvider>
          <AppRoutes />
        </AuthProvider>
      </BrowserRouter>
    </ConfigProvider>
  );
}
