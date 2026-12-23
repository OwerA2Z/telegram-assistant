import { useNavigate } from "react-router-dom";
import {
  Button,
  Card,
  Col,
  Empty,
  Row,
  Space,
  Spin,
  Statistic,
  Table,
  Tag,
  Typography,
} from "antd";
import {
  ApartmentOutlined,
  AppstoreOutlined,
  ArrowRightOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  PlayCircleOutlined,
  TeamOutlined,
  UserOutlined,
  WarningOutlined,
} from "@ant-design/icons";
import { useQuery } from "@tanstack/react-query";
import { fetchAccounts } from "../api/accounts";
import { fetchGroups } from "../api/groups";
import { fetchTaskStats } from "../api/tasks";
import { fetchLogs } from "../api/logs";
import { fetchPlaybookStats, type PlaybookRun } from "../api/playbooks";
import { PageHeader } from "../components/PageHeader";
import { formatIsoInTimeZone } from "../utils/timezone";

const RUN_STATUS_META: Record<string, { label: string; color: string }> = {
  pending: { label: "排队中", color: "default" },
  locking: { label: "申请锁", color: "processing" },
  running: { label: "执行中", color: "processing" },
  waiting: { label: "等待回复", color: "cyan" },
  cleaning: { label: "清理中", color: "orange" },
  completed: { label: "已完成", color: "green" },
  failed: { label: "失败", color: "red" },
  cancelled: { label: "已中止", color: "volcano" },
  human_paused: { label: "人工暂停", color: "magenta" },
};

export function Dashboard() {
  const navigate = useNavigate();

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
  const { data: playbookStats, isLoading: loadingPbStats } = useQuery({
    queryKey: ["playbooks", "stats"],
    queryFn: fetchPlaybookStats,
    refetchInterval: 15_000,
  });
  const { data: logsData, isLoading: loadingLogs } = useQuery({
    queryKey: ["logs", "success"],
    queryFn: () => fetchLogs(0, 1, undefined, "success"),
  });

  const loading =
    loadingAccts || loadingGrps || loadingStats || loadingPbStats || loadingLogs;
  const userAccounts = (accountsData?.items ?? []).filter(
    (account: { account_type: string }) => account.account_type === "user"
  );
  const activeUserAccounts = userAccounts.filter(
    (account: { status: string }) => account.status === "active"
  );

  if (loading) {
    return (
      <div style={{ display: "flex", justifyContent: "center", paddingTop: 120 }}>
        <Spin size="large" />
      </div>
    );
  }

  return (
    <Space direction="vertical" size={18} style={{ width: "100%" }}>
      <PageHeader
        title="运营总览"
        subtitle={
          <span>
            实时聚合账号、定时任务与协同剧本运行态势
            {playbookStats?.app_timezone ? `（系统时区：${playbookStats.app_timezone}）` : ""}
          </span>
        }
        extra={
          <>
            <Button onClick={() => navigate("/tasks")}>任务管理</Button>
            <Button
              type="primary"
              icon={<ApartmentOutlined />}
              onClick={() => navigate("/playbooks")}
            >
              管理协同剧本
            </Button>
          </>
        }
      />

      {/* 第一组：账号与发送基础资源 */}
      <Row gutter={[16, 16]}>
        <Col xs={24} sm={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "18px 20px" } }}>
            <Statistic
              title="发送账号数"
              value={accountsData?.total ?? userAccounts.length}
              prefix={<UserOutlined style={{ color: "#2563eb" }} />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "18px 20px" } }}>
            <Statistic
              title="已登录可用账号"
              value={activeUserAccounts.length}
              prefix={<CheckCircleOutlined style={{ color: "#16a34a" }} />}
              valueStyle={{ color: "#16a34a" }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "18px 20px" } }}>
            <Statistic
              title="发送目标群组"
              value={groupsData?.total ?? groupsData?.items?.length ?? 0}
              prefix={<TeamOutlined style={{ color: "#0284c7" }} />}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={6}>
          <Card className="app-kpi-card" styles={{ body: { padding: "18px 20px" } }}>
            <Statistic
              title="累计成功发送"
              value={logsData?.total ?? 0}
              prefix={<CheckCircleOutlined style={{ color: "#16a34a" }} />}
              valueStyle={{ color: "#16a34a" }}
            />
          </Card>
        </Col>
      </Row>

      {/* 第二组：协同剧本运行概览 + 最近运行 */}
      <Card
        className="app-section-card"
        title={
          <Space size={8}>
            <ApartmentOutlined style={{ color: "#2563eb" }} />
            <span>协同剧本概览</span>
          </Space>
        }
        extra={
          <Button type="link" size="small" onClick={() => navigate("/playbooks")}>
            前往协同剧本 <ArrowRightOutlined />
          </Button>
        }
      >
        <Row gutter={[16, 16]} style={{ marginBottom: 18 }}>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="定时启用 / 剧本总数"
                value={`${playbookStats?.active_scheduled_playbooks ?? 0} / ${playbookStats?.total_playbooks ?? 0}`}
                prefix={<ClockCircleOutlined style={{ color: "#2563eb" }} />}
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="当前运行中实例"
                value={playbookStats?.running_runs ?? 0}
                prefix={<PlayCircleOutlined style={{ color: "#0284c7" }} />}
                valueStyle={
                  (playbookStats?.running_runs ?? 0) > 0 ? { color: "#0284c7" } : undefined
                }
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="今日完成 / 失败"
                value={`${playbookStats?.today_completed_runs ?? 0} / ${playbookStats?.today_failed_runs ?? 0}`}
                prefix={<CheckCircleOutlined style={{ color: "#16a34a" }} />}
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="配额已满 / 已设配额"
                value={`${playbookStats?.quota_exhausted_playbooks ?? 0} / ${playbookStats?.quota_enabled_playbooks ?? 0}`}
                prefix={
                  <WarningOutlined
                    style={{
                      color:
                        (playbookStats?.quota_exhausted_playbooks ?? 0) > 0
                          ? "#d97706"
                          : "#64748b",
                    }}
                  />
                }
                valueStyle={
                  (playbookStats?.quota_exhausted_playbooks ?? 0) > 0
                    ? { color: "#d97706" }
                    : undefined
                }
              />
            </Card>
          </Col>
        </Row>

        <div style={{ marginBottom: 8 }}>
          <Typography.Text strong style={{ color: "#334155", fontSize: 13 }}>
            最近 5 次协同剧本运行
          </Typography.Text>
        </div>

        {playbookStats?.recent_runs && playbookStats.recent_runs.length > 0 ? (
          <Table<PlaybookRun>
            size="small"
            rowKey="id"
            pagination={false}
            dataSource={playbookStats.recent_runs}
            columns={[
              { title: "Run", dataIndex: "id", width: 72, render: (v: number) => `#${v}` },
              {
                title: "剧本",
                render: (_: unknown, r: PlaybookRun) => (
                  <Space size={6}>
                    <span style={{ fontWeight: 500 }}>{r.playbook_name || "-"}</span>
                    {r.playbook_code && <Tag color="geekblue">{r.playbook_code}</Tag>}
                  </Space>
                ),
              },
              {
                title: "来源",
                dataIndex: "trigger_source",
                width: 120,
                render: (src: string, r: PlaybookRun) => (
                  <Space size={4}>
                    <Tag color={src === "scheduled" ? "blue" : "default"}>
                      {src === "scheduled" ? "定时调度" : "手动执行"}
                    </Tag>
                    {r.ignore_quota_check && <Tag color="orange">强推</Tag>}
                  </Space>
                ),
              },
              {
                title: "状态",
                dataIndex: "status",
                width: 100,
                render: (st: string) => {
                  const meta = RUN_STATUS_META[st] ?? { label: st, color: "default" };
                  return <Tag color={meta.color}>{meta.label}</Tag>;
                },
              },
              {
                title: "开始时间",
                dataIndex: "started_at",
                width: 150,
                render: (v?: string | null) =>
                  v
                    ? formatIsoInTimeZone(
                        v,
                        playbookStats?.app_timezone || "Asia/Shanghai",
                        "MM-DD HH:mm:ss"
                      )
                    : "-",
              },
            ]}
          />
        ) : (
          <Empty
            image={Empty.PRESENTED_IMAGE_SIMPLE}
            description="暂无协同剧本运行记录"
            style={{ margin: "12px 0" }}
          />
        )}
      </Card>

      {/* 第三组：定时任务与任务集合 */}
      <Card
        className="app-section-card"
        title={
          <Space size={8}>
            <ClockCircleOutlined style={{ color: "#2563eb" }} />
            <span>定时任务与任务集合</span>
          </Space>
        }
        extra={
          <Space size={4}>
            <Button type="link" size="small" onClick={() => navigate("/task-sets")}>
              任务集合
            </Button>
            <Button type="link" size="small" onClick={() => navigate("/tasks")}>
              任务管理 <ArrowRightOutlined />
            </Button>
          </Space>
        }
      >
        <Row gutter={[16, 16]}>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="任务集合（启用/总数）"
                value={`${taskStats?.task_sets_active ?? 0} / ${taskStats?.task_sets_total ?? 0}`}
                prefix={<AppstoreOutlined style={{ color: "#2563eb" }} />}
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="运行中任务（总计）"
                value={taskStats?.active_total ?? 0}
                suffix={`/ ${taskStats?.total ?? 0}`}
                prefix={<ClockCircleOutlined style={{ color: "#0284c7" }} />}
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="手动任务（活跃/总数）"
                value={`${taskStats?.manual_active ?? 0} / ${taskStats?.manual_total ?? 0}`}
                prefix={<ClockCircleOutlined style={{ color: "#475569" }} />}
              />
            </Card>
          </Col>
          <Col xs={24} sm={12} lg={6}>
            <Card size="small" style={{ background: "#f8fafc", borderColor: "#e2e8f0" }}>
              <Statistic
                title="集合派生任务（活跃/总数）"
                value={`${taskStats?.managed_active ?? 0} / ${taskStats?.managed_total ?? 0}`}
                prefix={<AppstoreOutlined style={{ color: "#475569" }} />}
              />
            </Card>
          </Col>
        </Row>
      </Card>
    </Space>
  );
}
