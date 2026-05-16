import { useState } from "react";
import { Outlet, useNavigate, useLocation } from "react-router-dom";
import { Layout, Menu } from "antd";
import {
  DashboardOutlined,
  UserOutlined,
  TeamOutlined,
  ClockCircleOutlined,
  RobotOutlined,
  FileTextOutlined,
  SafetyCertificateOutlined,
  AuditOutlined,
  SettingOutlined,
} from "@ant-design/icons";

const { Sider, Content, Header } = Layout;

const menuItems = [
  { key: "/dashboard", icon: <DashboardOutlined />, label: "Dashboard" },
  { key: "/accounts", icon: <UserOutlined />, label: "账号管理" },
  { key: "/groups", icon: <TeamOutlined />, label: "群组管理" },
  { key: "/tasks", icon: <ClockCircleOutlined />, label: "任务管理" },
  { key: "/bot-replies", icon: <RobotOutlined />, label: "Bot 回复规则" },
  { key: "/logs", icon: <FileTextOutlined />, label: "发送日志" },
  { key: "/account-secret-audit-logs", icon: <AuditOutlined />, label: "密钥审计日志" },
  { key: "/admin-users", icon: <SafetyCertificateOutlined />, label: "管理员管理" },
  { key: "/system-settings", icon: <SettingOutlined />, label: "系统设置" },
];

export function AppLayout() {
  const [collapsed, setCollapsed] = useState(false);
  const navigate = useNavigate();
  const location = useLocation();

  return (
    <Layout style={{ minHeight: "100vh" }}>
      <Sider
        collapsible
        collapsed={collapsed}
        onCollapse={setCollapsed}
        theme="dark"
      >
        <div
          style={{
            height: 64,
            display: "flex",
            alignItems: "center",
            justifyContent: "center",
            color: "#fff",
            fontSize: collapsed ? 14 : 18,
            fontWeight: 700,
            whiteSpace: "nowrap",
            overflow: "hidden",
          }}
        >
          {collapsed ? "TG" : "Telegram Assistant"}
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
        <Content style={{ margin: 16, padding: 24, background: "#fff", borderRadius: 8 }}>
          <Outlet />
        </Content>
      </Layout>
    </Layout>
  );
}
