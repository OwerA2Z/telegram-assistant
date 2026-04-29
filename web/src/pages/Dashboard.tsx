import { Card, Col, Row, Statistic, Spin, Alert } from "antd";
import {
  UserOutlined,
  TeamOutlined,
  ClockCircleOutlined,
  CheckCircleOutlined,
} from "@ant-design/icons";
import { useQuery } from "@tanstack/react-query";
import { fetchAccounts } from "../api/accounts";
import { fetchGroups } from "../api/groups";
import { fetchTasks } from "../api/tasks";
import { fetchLogs } from "../api/logs";

export function Dashboard() {
  const { data: accountsData, isLoading: loadingAccts } = useQuery({
    queryKey: ["accounts"],
    queryFn: () => fetchAccounts(0, 100),
  });
  const { data: groupsData, isLoading: loadingGrps } = useQuery({
    queryKey: ["groups"],
    queryFn: () => fetchGroups(0, 100),
  });
  const { data: tasksData, isLoading: loadingTasks } = useQuery({
    queryKey: ["tasks", "all"],
    queryFn: () => fetchTasks(0, 100),
  });
  const { data: logsData, isLoading: loadingLogs } = useQuery({
    queryKey: ["logs", "success"],
    queryFn: () => fetchLogs(0, 100, undefined, "success"),
  });

  const loading = loadingAccts || loadingGrps || loadingTasks || loadingLogs;
  const userAccounts = (accountsData?.items ?? []).filter(
    (account: { account_type: string }) => account.account_type === "user"
  );
  const activeUserAccounts = userAccounts.filter(
    (account: { status: string }) => account.status === "active"
  );

  if (loading) {
    return <Spin size="large" style={{ display: "block", marginTop: 100 }} />;
  }

  return (
    <div>
      <h2>一期运营看板</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="当前看板展示的是多后台用户隔离后的核心运营数据：用户发送账号定时发送 + 各后台用户自有 Bot 自动回复。"
      />
      <Row gutter={[16, 16]}>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="发送账号数"
              value={userAccounts.length}
              prefix={<UserOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="已登录账号"
              value={activeUserAccounts.length}
              prefix={<CheckCircleOutlined />}
              valueStyle={{ color: "#3f8600" }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="发送目标群组"
              value={groupsData?.items?.length ?? 0}
              prefix={<TeamOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="运行中任务"
              value={
                tasksData?.items?.filter((t: { status: string }) => t.status === "active")
                  .length ?? 0
              }
              prefix={<ClockCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="成功发送记录"
              value={logsData?.total ?? 0}
              prefix={<CheckCircleOutlined />}
              valueStyle={{ color: "#3f8600" }}
            />
          </Card>
        </Col>
      </Row>
    </div>
  );
}
