import { useMemo } from "react";
import { Select, Space, Table, Tag } from "antd";
import { useQuery } from "@tanstack/react-query";
import dayjs from "dayjs";
import { useSearchParams } from "react-router-dom";
import {
  fetchAccounts,
  fetchAccountSecretAuditLogs,
  type Account,
  type AccountSecretAuditLog,
} from "../api/accounts";

export function AccountSecretAuditLogs() {
  const [searchParams, setSearchParams] = useSearchParams();
  const accountIdParam = searchParams.get("accountId");
  const accountId = accountIdParam ? Number(accountIdParam) : undefined;

  const { data, isLoading } = useQuery({
    queryKey: ["account-secret-audit-logs", accountId],
    queryFn: () => fetchAccountSecretAuditLogs(0, 200, accountId),
    refetchInterval: 5000,
  });

  const { data: accountData } = useQuery({
    queryKey: ["accounts", "options"],
    queryFn: () => fetchAccounts(0, 200),
  });

  const accountOptions = useMemo(
    () =>
      (accountData?.items ?? []).map((item: Account) => ({
        label: item.name || `账号 ${item.id}`,
        value: item.id,
      })),
    [accountData]
  );

  const handleAccountChange = (value: number | undefined) => {
    if (!value) {
      setSearchParams({});
      return;
    }
    // 用 URL 同步当前筛选账号，方便从账号页跳转后直接看到对应审计记录。
    setSearchParams({ accountId: String(value) });
  };

  const secretTypeLabel: Record<string, string> = {
    api_credentials: "API 凭据",
    bot_token: "Bot Token",
  };

  const typeColor: Record<string, string> = {
    user: "blue",
    bot: "purple",
  };

  const columns = [
    { title: "ID", dataIndex: "id", width: 80 },
    {
      title: "账号",
      width: 180,
      render: (_: unknown, record: AccountSecretAuditLog) =>
        record.account_name || `账号 ${record.account_id}`,
    },
    {
      title: "类型",
      width: 100,
      render: (_: unknown, record: AccountSecretAuditLog) => (
        <Tag color={typeColor[record.account_type] ?? "default"}>
          {record.account_type === "bot" ? "Bot" : "用户"}
        </Tag>
      ),
    },
    {
      title: "密钥类别",
      width: 120,
      render: (_: unknown, record: AccountSecretAuditLog) =>
        secretTypeLabel[record.secret_type] ?? record.secret_type,
    },
    {
      title: "变更字段",
      width: 220,
      render: (_: unknown, record: AccountSecretAuditLog) => (
        <Space wrap>
          {record.updated_fields.map((field) => (
            <Tag key={field}>{field}</Tag>
          ))}
        </Space>
      ),
    },
    {
      title: "更新时间",
      dataIndex: "created_at",
      width: 180,
      render: (value?: string) => (value ? dayjs(value).format("YYYY-MM-DD HH:mm:ss") : "-"),
    },
  ];

  return (
    <div>
      <h2>账号密钥审计日志</h2>
      <div style={{ marginBottom: 12, color: "#666" }}>
        这里只记录“谁更新了哪个账号的哪些密钥字段”，不会展示任何 API HASH 或 Bot Token 明文。
      </div>
      <Space style={{ marginBottom: 16 }} wrap>
        <Select
          placeholder="筛选账号"
          allowClear
          style={{ width: 220 }}
          value={accountId}
          onChange={handleAccountChange}
          options={accountOptions}
        />
      </Space>
      <Table
        rowKey="id"
        columns={columns}
        dataSource={data?.items ?? []}
        loading={isLoading}
        pagination={{ pageSize: 20 }}
        scroll={{ x: 900 }}
      />
    </div>
  );
}
