import { useState } from "react";
import { useNavigate } from "react-router-dom";
import { Form, Input, Button, Card, message, Typography } from "antd";
import { UserOutlined, LockOutlined, ApartmentOutlined } from "@ant-design/icons";
import { useAuth } from "../contexts/AuthContext";
import { useAppBranding } from "../hooks/useAppBranding";

export function Login() {
  const [loading, setLoading] = useState(false);
  const { login } = useAuth();
  const { appName } = useAppBranding();
  const navigate = useNavigate();

  const onFinish = async (vals: { username: string; password: string }) => {
    setLoading(true);
    try {
      await login(vals.username, vals.password);
      message.success("登录成功");
      navigate("/dashboard", { replace: true });
    } catch {
      message.error("用户名或密码错误");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="app-login-page">
      <Card className="app-login-card" styles={{ body: { padding: "36px 32px 28px" } }}>
        <div style={{ textAlign: "center", marginBottom: 28 }}>
          <div
            style={{
              width: 48,
              height: 48,
              margin: "0 auto 14px",
              borderRadius: 12,
              background: "linear-gradient(135deg, #3b82f6 0%, #2563eb 100%)",
              color: "#fff",
              display: "flex",
              alignItems: "center",
              justifyContent: "center",
              fontSize: 22,
              boxShadow: "0 8px 20px rgba(37, 99, 235, 0.32)",
            }}
          >
            <ApartmentOutlined />
          </div>
          <Typography.Title level={3} style={{ margin: "0 0 6px", color: "#0f172a" }}>
            {appName}
          </Typography.Title>
          <Typography.Text type="secondary" style={{ fontSize: 13 }}>
            多账号定时任务与协同剧本调度管理后台
          </Typography.Text>
        </div>
        <Form layout="vertical" onFinish={onFinish} autoComplete="off">
          <Form.Item
            name="username"
            label="管理员账号"
            rules={[{ required: true, message: "请输入用户名" }]}
          >
            <Input prefix={<UserOutlined style={{ color: "#94a3b8" }} />} placeholder="请输入用户名" size="large" />
          </Form.Item>
          <Form.Item
            name="password"
            label="登录密码"
            rules={[{ required: true, message: "请输入密码" }]}
          >
            <Input.Password
              prefix={<LockOutlined style={{ color: "#94a3b8" }} />}
              placeholder="请输入密码"
              size="large"
            />
          </Form.Item>
          <Form.Item style={{ marginBottom: 4, marginTop: 20 }}>
            <Button type="primary" htmlType="submit" block size="large" loading={loading}>
              登录后台
            </Button>
          </Form.Item>
        </Form>
      </Card>
    </div>
  );
}
