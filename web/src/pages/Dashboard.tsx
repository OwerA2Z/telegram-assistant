import { Card, Col, Row, Statistic, Spin, Alert } from "antd";
import {
  UserOutlined,
  TeamOutlined,
  ClockCircleOutlined,
  CheckCircleOutlined,
  AppstoreOutlined,
} from "@ant-design/icons";
import { useQuery } from "@tanstack/react-query";
import { fetchAccounts } from "../api/accounts";
import { fetchGroups } from "../api/groups";
import { fetchTaskStats } from "../api/tasks";
import { fetchLogs } from "../api/logs";

export function Dashboard() {
  const { data: accountsData, isLoading: loadingAccts } = useQuery({
    queryKey: ["accounts"],
    queryFn: () => fetchAccounts(0, 200),
  });
  const { data: groupsData, isLoading: loadingGrps } = useQuery({
    queryKey: ["groups"],
    queryFn: () => fetchGroups(0, 200),
  });
  const { data: taskStats, isLoading: loadingStats } = useQuery({
    queryKey: ["tasks", "stats"],
    queryFn: fetchTaskStats,
  });
  const { data: logsData, isLoading: loadingLogs } = useQuery({
    queryKey: ["logs", "success"],
    queryFn: () => fetchLogs(0, 1, undefined, "success"),
  });

  const loading = loadingAccts || loadingGrps || loadingStats || loadingLogs;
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
      <h2>运营总览</h2>
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 16 }}
        message="统计数据由服务端实时聚合，准确区分普通手动任务与任务集合受管派生任务，不受分页上限影响。"
      />
      <Row gutter={[16, 16]}>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="发送账号数"
              value={accountsData?.total ?? userAccounts.length}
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
              value={groupsData?.total ?? groupsData?.items?.length ?? 0}
              prefix={<TeamOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="任务集合（启用/总数）"
              value={`${taskStats?.task_sets_active ?? 0} / ${taskStats?.task_sets_total ?? 0}`}
              prefix={<AppstoreOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="运行中任务（总计）"
              value={taskStats?.active_total ?? 0}
              suffix={`/ ${taskStats?.total ?? 0}`}
              prefix={<ClockCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="手动任务（活跃/总数）"
              value={`${taskStats?.manual_active ?? 0} / ${taskStats?.manual_total ?? 0}`}
              prefix={<ClockCircleOutlined />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card>
            <Statistic
              title="集合派生任务（活跃/总数）"
              value={`${taskStats?.managed_active ?? 0} / ${taskStats?.managed_total ?? 0}`}
              prefix={<AppstoreOutlined />}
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
