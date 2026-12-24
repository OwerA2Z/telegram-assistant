import { useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Button,
  Form,
  Input,
  Modal,
  Popconfirm,
  Space,
  Switch,
  Table,
  Tag,
  message,
} from "antd";
import { PlusOutlined } from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";

import {
  createAdminUser,
  fetchAdminUsers,
  updateAdminUserPassword,
  updateAdminUserStatus,
  type AdminUser,
} from "../api/adminUsers";
import { useAuth } from "../contexts/AuthContext";

type CreateFormValues = {
  username: string;
  password: string;
};

type PasswordFormValues = {
  password: string;
};

export function AdminUsers() {
  const [createOpen, setCreateOpen] = useState(false);
  const [passwordOpen, setPasswordOpen] = useState(false);
  const [targetUser, setTargetUser] = useState<AdminUser | null>(null);
  const [createForm] = Form.useForm<CreateFormValues>();
  const [passwordForm] = Form.useForm<PasswordFormValues>();
  const qc = useQueryClient();
  const { username } = useAuth();

  const { data, isLoading } = useQuery({
    queryKey: ["admin-users"],
    queryFn: () => fetchAdminUsers(0, 100),
  });

  const createMut = useMutation({
    mutationFn: (values: CreateFormValues) => createAdminUser(values),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["admin-users"] });
      setCreateOpen(false);
      createForm.resetFields();
      message.success("管理员已创建");
    },
  });

  const passwordMut = useMutation({
    mutationFn: ({ id, password }: { id: number; password: string }) =>
      updateAdminUserPassword(id, password),
    onSuccess: () => {
      qc.invalidateQueries({ queryKey: ["admin-users"] });
      qc.invalidateQueries({ queryKey: ["auth", "me"] });
      setPasswordOpen(false);
      setTargetUser(null);
      passwordForm.resetFields();
      message.success("密码已更新");
    },
  });

  const statusMut = useMutation({
    mutationFn: ({ id, is_active }: { id: number; is_active: boolean }) =>
      updateAdminUserStatus(id, is_active),
    onSuccess: (_, variables) => {
      qc.invalidateQueries({ queryKey: ["admin-users"] });
      message.success(variables.is_active ? "管理员已启用" : "管理员已禁用");
    },
  });

  const columns = [
    { title: "编号", dataIndex: "id", width: 70 },
    { title: "管理员账号", dataIndex: "username", width: 180 },
    {
      title: "账号状态",
      dataIndex: "is_active",
      width: 100,
      render: (value: boolean) => (
        <Tag color={value ? "success" : "error"}>{value ? "已启用" : "已停用"}</Tag>
      ),
    },
    {
      title: "上次登录",
      dataIndex: "last_login_at",
      width: 180,
      render: (value?: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "创建时间",
      dataIndex: "created_at",
      width: 180,
      render: (value?: string) => (value ? dayjs(value).format("MM-DD HH:mm:ss") : "-"),
    },
    {
      title: "操作",
      key: "actions",
      render: (_: unknown, record: AdminUser) => {
        const isCurrentUser = record.username === username;
        return (
          <Space wrap>
            <Button
              size="small"
              onClick={() => {
                setTargetUser(record);
                passwordForm.resetFields();
                setPasswordOpen(true);
              }}
            >
              修改密码
            </Button>
            {record.is_active ? (
              <Popconfirm
                title={isCurrentUser ? "不能停用当前登录账号" : "确认停用该管理员？"}
                onConfirm={() =>
                  !isCurrentUser &&
                  statusMut.mutate({ id: record.id, is_active: false })
                }
                disabled={isCurrentUser}
              >
                <Button size="small" danger disabled={isCurrentUser}>
                  停用
                </Button>
              </Popconfirm>
            ) : (
              <Button
                size="small"
                onClick={() => statusMut.mutate({ id: record.id, is_active: true })}
              >
                启用
              </Button>
            )}
          </Space>
        );
      },
    },
  ];

  return (
    <div>
      <PageHeader
        title="管理员管理"
        subtitle="管理可登录后台的管理员账号、登录密码与启用状态；当前登录账号支持修改密码，但不能停用自己。"
        extra={
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={() => {
              createForm.resetFields();
              setCreateOpen(true);
            }}
          >
            新增管理员
          </Button>
        }
      />
      <Table
        rowKey="id"
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={false}
      />

      <Modal
        title="新增管理员"
        open={createOpen}
        onCancel={() => setCreateOpen(false)}
        onOk={() => createForm.submit()}
        confirmLoading={createMut.isPending}
      >
        <Form form={createForm} layout="vertical" onFinish={(values) => createMut.mutate(values)}>
          <Form.Item
            name="username"
            label="用户名"
            rules={[{ required: true, message: "请输入用户名" }]}
          >
            <Input />
          </Form.Item>
          <Form.Item
            name="password"
            label="初始密码"
            rules={[{ required: true, message: "请输入初始密码" }]}
          >
            <Input.Password />
          </Form.Item>
        </Form>
      </Modal>

      <Modal
        title={targetUser ? `修改密码 - ${targetUser.username}` : "修改密码"}
        open={passwordOpen}
        onCancel={() => {
          setPasswordOpen(false);
          setTargetUser(null);
        }}
        onOk={() => passwordForm.submit()}
        confirmLoading={passwordMut.isPending}
      >
        <Form
          form={passwordForm}
          layout="vertical"
          onFinish={(values) => {
            if (!targetUser) {
              return;
            }
            passwordMut.mutate({ id: targetUser.id, password: values.password });
          }}
        >
          <Form.Item
            name="password"
            label="新密码"
            rules={[{ required: true, message: "请输入新密码" }]}
          >
            <Input.Password />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
