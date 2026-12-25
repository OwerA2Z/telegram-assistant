import { lazy } from "react";
import { BrowserRouter, Routes, Route, Navigate } from "react-router-dom";
import { ConfigProvider, type ThemeConfig } from "antd";
import zhCN from "antd/locale/zh_CN";
import { AuthProvider, useAuth } from "./contexts/AuthContext";
import { AppLayout } from "./components/AppLayout";
import { ErrorBoundary } from "./components/ErrorBoundary";
import { Login } from "./pages/Login";

const Dashboard = lazy(() =>
  import("./pages/Dashboard").then((m) => ({ default: m.Dashboard }))
);
const Accounts = lazy(() =>
  import("./pages/Accounts").then((m) => ({ default: m.Accounts }))
);
const Groups = lazy(() =>
  import("./pages/Groups").then((m) => ({ default: m.Groups }))
);
const Tasks = lazy(() =>
  import("./pages/Tasks").then((m) => ({ default: m.Tasks }))
);
const TaskSets = lazy(() =>
  import("./pages/TaskSets").then((m) => ({ default: m.TaskSets }))
);
const Playbooks = lazy(() =>
  import("./pages/Playbooks").then((m) => ({ default: m.Playbooks }))
);
const Logs = lazy(() =>
  import("./pages/Logs").then((m) => ({ default: m.Logs }))
);
const TranscriptCaptures = lazy(() =>
  import("./pages/TranscriptCaptures").then((m) => ({
    default: m.TranscriptCaptures,
  }))
);
const AdminUsers = lazy(() =>
  import("./pages/AdminUsers").then((m) => ({ default: m.AdminUsers }))
);
const TaskQueue = lazy(() =>
  import("./pages/TaskQueue").then((m) => ({ default: m.TaskQueue }))
);
const SystemSettings = lazy(() =>
  import("./pages/SystemSettings").then((m) => ({ default: m.SystemSettings }))
);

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
        <Route path="/transcript-captures" element={<TranscriptCaptures />} />
        <Route path="/admin-users" element={<AdminUsers />} />
        <Route path="/system-settings" element={<SystemSettings />} />
      </Route>
      <Route path="*" element={<Navigate to="/dashboard" replace />} />
    </Routes>
  );
}

export const APP_THEME: ThemeConfig = {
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
};

export function App() {
  return (
    <ConfigProvider locale={zhCN} theme={APP_THEME}>
      <ErrorBoundary scope="app">
        <BrowserRouter>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </BrowserRouter>
      </ErrorBoundary>
    </ConfigProvider>
  );
}
