import { Suspense, useState } from "react";
import { Outlet, useNavigate, useLocation } from "react-router-dom";
import { Alert, Avatar, Button, Dropdown, Layout, Menu, Space, Spin, Typography, message } from "antd";
import type { MenuProps } from "antd";
import {
  DashboardOutlined,
  UserOutlined,
  TeamOutlined,
  ClockCircleOutlined,
  FileTextOutlined,
  ReadOutlined,
  SafetyCertificateOutlined,
  UnorderedListOutlined,
  SettingOutlined,
  ApartmentOutlined,
  AppstoreOutlined,
  MenuFoldOutlined,
  MenuUnfoldOutlined,
  LogoutOutlined,
  KeyOutlined,
  DownOutlined,
} from "@ant-design/icons";
import { useAuth } from "../contexts/AuthContext";
import { useAppBranding } from "../hooks/useAppBranding";
import { ErrorBoundary } from "./ErrorBoundary";

const { Sider, Header, Content } = Layout;

const ROUTE_TITLES: Record<string, string> = {
  "/dashboard": "运营总览",
  "/playbooks": "协同剧本",
  "/tasks": "任务管理",
  "/task-sets": "任务集合",
  "/accounts": "账号管理",
  "/groups": "群组管理",
  "/task-queue": "任务队列",
  "/logs": "发送日志",
  "/transcript-captures": "实录采集",
  "/system-settings": "系统设置",
  "/admin-users": "管理员管理",
};

const groupedMenuItems: MenuProps["items"] = [
  {
    type: "group",
    label: "概览",
    children: [{ key: "/dashboard", icon: <DashboardOutlined />, label: "运营总览" }],
  },
  {
    type: "group",
    label: "自动化调度",
    children: [
      { key: "/playbooks", icon: <ApartmentOutlined />, label: "协同剧本" },
      { key: "/tasks", icon: <ClockCircleOutlined />, label: "任务管理" },
      { key: "/task-sets", icon: <AppstoreOutlined />, label: "任务集合" },
    ],
  },
  {
    type: "group",
    label: "资源与队列",
    children: [
      { key: "/accounts", icon: <UserOutlined />, label: "账号管理" },
      { key: "/groups", icon: <TeamOutlined />, label: "群组管理" },
      { key: "/task-queue", icon: <UnorderedListOutlined />, label: "任务队列" },
      { key: "/logs", icon: <FileTextOutlined />, label: "发送日志" },
      { key: "/transcript-captures", icon: <ReadOutlined />, label: "实录采集" },
    ],
  },
  {
    type: "group",
    label: "系统与安全",
    children: [
      { key: "/system-settings", icon: <SettingOutlined />, label: "系统设置" },
      { key: "/admin-users", icon: <SafetyCertificateOutlined />, label: "管理员管理" },
    ],
  },
];

const flatMenuItems: MenuProps["items"] = [
  { key: "/dashboard", icon: <DashboardOutlined />, label: "运营总览" },
  { key: "/playbooks", icon: <ApartmentOutlined />, label: "协同剧本" },
  { key: "/tasks", icon: <ClockCircleOutlined />, label: "任务管理" },
  { key: "/task-sets", icon: <AppstoreOutlined />, label: "任务集合" },
  { key: "/accounts", icon: <UserOutlined />, label: "账号管理" },
  { key: "/groups", icon: <TeamOutlined />, label: "群组管理" },
  { key: "/task-queue", icon: <UnorderedListOutlined />, label: "任务队列" },
  { key: "/logs", icon: <FileTextOutlined />, label: "发送日志" },
  { key: "/transcript-captures", icon: <ReadOutlined />, label: "实录采集" },
  { key: "/system-settings", icon: <SettingOutlined />, label: "系统设置" },
  { key: "/admin-users", icon: <SafetyCertificateOutlined />, label: "管理员管理" },
];

export function AppLayout() {
  const [collapsed, setCollapsed] = useState(false);
  const navigate = useNavigate();
  const location = useLocation();
  const { username, isDefaultPassword, logout } = useAuth();
  const { appName, shortName } = useAppBranding();

  const currentTitle = ROUTE_TITLES[location.pathname] ?? appName;
  const isCanvasLayoutPage =
    location.pathname === "/dashboard" || location.pathname === "/playbooks";

  const handleLogout = () => {
    logout();
    message.success("已退出登录");
    navigate("/login", { replace: true });
  };

  const userMenuItems: MenuProps["items"] = [
    {
      key: "admin-users",
      icon: <KeyOutlined />,
      label: "修改密码 / 管理员设置",
      onClick: () => navigate("/admin-users"),
    },
    { type: "divider" },
    {
      key: "logout",
      icon: <LogoutOutlined />,
      label: "退出登录",
      danger: true,
      onClick: handleLogout,
    },
  ];

  return (
    <Layout className="app-layout-root">
      <Sider
        collapsible
        collapsed={collapsed}
        onCollapse={setCollapsed}
        trigger={null}
        width={224}
        collapsedWidth={68}
        theme="dark"
        style={{
          position: "sticky",
          top: 0,
          height: "100vh",
          overflowY: "auto",
          borderRight: "1px solid rgba(255, 255, 255, 0.06)",
        }}
      >
        <div
          className={`app-sider-brand${collapsed ? " collapsed" : ""}`}
          title={appName}
          style={{ cursor: "pointer" }}
          onClick={() => navigate("/dashboard")}
        >
          <span className="app-sider-brand-badge">
            {(shortName || appName || "TG").slice(0, 2).toUpperCase()}
          </span>
          {!collapsed && <span className="app-sider-brand-title">{appName}</span>}
        </div>
        <Menu
          theme="dark"
          mode="inline"
          selectedKeys={[location.pathname]}
          items={collapsed ? flatMenuItems : groupedMenuItems}
          onClick={({ key }) => navigate(key)}
          style={{ borderInlineEnd: "none", padding: "6px 0 16px" }}
        />
      </Sider>
      <Layout style={{ minWidth: 0 }}>
        <Header className="app-top-header">
          <Space size={12} align="center">
            <Button
              type="text"
              aria-label={collapsed ? "展开侧边栏" : "收起侧边栏"}
              icon={collapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />}
              onClick={() => setCollapsed((prev) => !prev)}
              style={{ fontSize: 16, width: 34, height: 34 }}
            />
            <Typography.Text strong style={{ fontSize: 15, color: "#0f172a" }}>
              {currentTitle}
            </Typography.Text>
          </Space>

          <Space size={12} align="center">
            <Dropdown menu={{ items: userMenuItems }} placement="bottomRight" trigger={["click"]}>
              <Button
                type="text"
                style={{
                  height: 36,
                  padding: "0 10px",
                  display: "inline-flex",
                  alignItems: "center",
                  gap: 8,
                }}
              >
                <Avatar
                  size={26}
                  icon={<UserOutlined />}
                  style={{ backgroundColor: "#2563eb" }}
                />
                <Typography.Text style={{ color: "#334155", fontWeight: 500 }}>
                  {username || "管理员"}
                </Typography.Text>
                <DownOutlined style={{ fontSize: 11, color: "#94a3b8" }} />
              </Button>
            </Dropdown>
          </Space>
        </Header>

        {isDefaultPassword && (
          <Alert
            type="warning"
            showIcon
            banner
            message="安全提醒：当前默认管理员仍在使用内置初始弱密码，请尽快修改为强密码以保障后台安全。"
            action={
              <Button
                size="small"
                type="primary"
                danger
                onClick={() => navigate("/admin-users")}
              >
                立即修改密码
              </Button>
            }
          />
        )}

        <Content className="app-main-content">
          <ErrorBoundary
            scope="route"
            resetKey={location.pathname}
            onBackHome={() => navigate("/dashboard", { replace: true })}
          >
            <Suspense
              fallback={
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "center",
                    minHeight: 320,
                    width: "100%",
                  }}
                >
                  <Spin size="large" tip="页面加载中...">
                    <div style={{ width: 120, height: 64 }} />
                  </Spin>
                </div>
              }
            >
              {isCanvasLayoutPage ? (
                <Outlet />
              ) : (
                <div className="app-page-surface">
                  <Outlet />
                </div>
              )}
            </Suspense>
          </ErrorBoundary>
        </Content>
      </Layout>
    </Layout>
  );
}
