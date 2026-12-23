import { useState } from "react";
import { Outlet, useNavigate, useLocation } from "react-router-dom";
import { Alert, Button, Layout, Menu } from "antd";
import {
  DashboardOutlined,
  UserOutlined,
  TeamOutlined,
  ClockCircleOutlined,
  FileTextOutlined,
  SafetyCertificateOutlined,
  UnorderedListOutlined,
  SettingOutlined,
  ApartmentOutlined,
  AppstoreOutlined,
} from "@ant-design/icons";
import { useAuth } from "../contexts/AuthContext";
import { useAppBranding } from "../hooks/useAppBranding";

const { Sider, Content } = Layout;

const menuItems = [
  { key: "/dashboard", icon: <DashboardOutlined />, label: "总览" },
  { key: "/accounts", icon: <UserOutlined />, label: "账号管理" },
  { key: "/groups", icon: <TeamOutlined />, label: "群组管理" },
  { key: "/task-sets", icon: <AppstoreOutlined />, label: "任务集合" },
  { key: "/tasks", icon: <ClockCircleOutlined />, label: "任务管理" },
  { key: "/playbooks", icon: <ApartmentOutlined />, label: "协同剧本" },
  { key: "/logs", icon: <FileTextOutlined />, label: "发送日志" },
  { key: "/task-queue", icon: <UnorderedListOutlined />, label: "任务队列" },
  { key: "/admin-users", icon: <SafetyCertificateOutlined />, label: "管理员管理" },
  { key: "/system-settings", icon: <SettingOutlined />, label: "系统设置" },
];

export function AppLayout() {
  const [collapsed, setCollapsed] = useState(false);
  const navigate = useNavigate();
  const location = useLocation();
  const { isDefaultPassword } = useAuth();
  const { appName, shortName } = useAppBranding();

  return (
    <Layout style={{ minHeight: "100vh" }}>
      <Sider
        collapsible
        collapsed={collapsed}
        onCollapse={setCollapsed}
        theme="dark"
      >
        <div
          title={appName}
          style={{
            height: 64,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            padding: "0 12px",
            color: "#fff",
            fontSize: collapsed ? 14 : 17,
            fontWeight: 700,
            whiteSpace: "nowrap",
            overflow: "hidden",
            textOverflow: "ellipsis",
          }}
        >
          {collapsed ? shortName : appName}
        </div>
        <Menu
          theme="dark"
          mode="inline"
          selectedKeys={[location.pathname]}
          items={menuItems}
          onClick={({ key }) => navigate(key)}
        />
      </Sider>
      <Layout>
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
        <Content style={{ margin: 16, padding: 24, background: "#fff", borderRadius: 8 }}>
          <Outlet />
        </Content>
      </Layout>
    </Layout>
  );
}
