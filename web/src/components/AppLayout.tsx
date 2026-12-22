import { useState } from "react";
import { Outlet, useNavigate, useLocation } from "react-router-dom";
import { Layout, Menu } from "antd";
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
          {collapsed ? "修仙" : "凡人修仙助手"}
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
