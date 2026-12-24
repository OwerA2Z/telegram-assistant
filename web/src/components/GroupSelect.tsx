import { useMemo } from "react";
import { Alert, Button, Select, Space, Tag, Typography } from "antd";
import type { SelectProps } from "antd";
import { ReloadOutlined } from "@ant-design/icons";
import { useQuery } from "@tanstack/react-query";
import { fetchAllGroups, type Group } from "../api/groups";

export interface GroupSelectProps
  extends Omit<SelectProps<number>, "options" | "filterOption" | "loading"> {
  /** 是否在下拉中展示全部已停用群组；默认仅展示启用群组 + 当前已选中的停用存量群组（兜底回显） */
  includeInactive?: boolean;
  /** 当历史记录关联的群组已不在接口返回中时的名称兜底 */
  fallbackGroupName?: string | null;
}

interface GroupOptionItem {
  value: number;
  label: string;
  searchText: string;
  isActive: boolean;
  group?: Group;
}

/**
 * R05 / R-06 全站统一可搜索全量群组选择器：
 * - 使用独立缓存键 ["groups", "all"]，与列表分页和首页摘要互不污染；
 * - Fail-Closed 全量加载突破 100/200 分页截断；失败时展示重试按钮且绝不清空当前已选值；
 * - 支持按群名 / 群 ID / @用户名搜索；对已停用历史存量群组自动保留可读兜底回显。
 */
export function GroupSelect({
  value,
  includeInactive = false,
  fallbackGroupName,
  placeholder = "输入群名称、群 ID 或 @用户名搜索选择",
  allowClear,
  ...rest
}: GroupSelectProps) {
  const {
    data: allGroups,
    isLoading,
    isError,
    error,
    refetch,
    isFetching,
  } = useQuery({
    queryKey: ["groups", "all"],
    queryFn: fetchAllGroups,
    staleTime: 30_000,
    retry: 1,
  });

  const options = useMemo<GroupOptionItem[]>(() => {
    const list = allGroups ?? [];
    const byId = new Map<number, Group>();
    for (const g of list) {
      byId.set(g.id, g);
    }

    const result: GroupOptionItem[] = [];
    for (const g of list) {
      if (!includeInactive && !g.is_active && g.id !== value) {
        continue;
      }
      const idText = g.chat_id != null ? String(g.chat_id) : "";
      const userText = g.username ? `@${g.username.replace(/^@/, "")}` : "";
      const inactiveTag = g.is_active ? "" : "（已停用）";
      const displayLabel = [g.name + inactiveTag, userText, idText]
        .filter(Boolean)
        .join(" · ");
      result.push({
        value: g.id,
        label: displayLabel,
        searchText: `${g.name} ${g.username ?? ""} @${g.username ?? ""} ${idText} ${g.id}`.toLowerCase(),
        isActive: g.is_active,
        group: g,
      });
    }

    // 兜底：若当前表单已选中某历史 group_id 但未出现在列表中（或列表加载失败时），保留人类可读回显不丢值
    if (typeof value === "number" && !byId.has(value)) {
      const labelName = fallbackGroupName
        ? `${fallbackGroupName}（已停用/历史群组）`
        : `历史群组 #${value}（已停用或待加载）`;
      result.unshift({
        value,
        label: labelName,
        searchText: `${labelName} ${value}`.toLowerCase(),
        isActive: false,
      });
    }

    return result;
  }, [allGroups, includeInactive, value, fallbackGroupName]);

  return (
    <div style={{ width: "100%" }}>
      <Select<number>
        showSearch
        allowClear={allowClear}
        value={value}
        loading={isLoading || isFetching}
        placeholder={placeholder}
        optionFilterProp="searchText"
        filterOption={(input, option) => {
          const kw = input.trim().toLowerCase();
          if (!kw) return true;
          const opt = option as unknown as GroupOptionItem | undefined;
          return (opt?.searchText ?? "").includes(kw);
        }}
        options={options}
        optionRender={(oriOption) => {
          const opt = oriOption.data as unknown as GroupOptionItem;
          const grp = opt.group;
          return (
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
                gap: 8,
              }}
            >
              <Space size={6} wrap>
                <span style={{ fontWeight: 500 }}>{grp ? grp.name : opt.label}</span>
                {!opt.isActive && <Tag color="default">已停用</Tag>}
                {grp?.username && (
                  <Typography.Text type="secondary" style={{ fontSize: 12 }}>
                    @{grp.username.replace(/^@/, "")}
                  </Typography.Text>
                )}
              </Space>
              {grp?.chat_id != null && (
                <Typography.Text type="secondary" style={{ fontSize: 12, fontFamily: "monospace" }}>
                  {grp.chat_id}
                </Typography.Text>
              )}
            </div>
          );
        }}
        notFoundContent={
          isError ? (
            <div style={{ padding: 8 }}>
              <Alert
                type="error"
                showIcon
                message={(error as Error)?.message || "群组列表加载失败"}
                action={
                  <Button
                    size="small"
                    icon={<ReloadOutlined />}
                    loading={isFetching}
                    onClick={() => refetch()}
                  >
                    重试
                  </Button>
                }
              />
            </div>
          ) : isLoading ? (
            "正在加载全部群组..."
          ) : (
            "未找到匹配的群组"
          )
        }
        {...rest}
      />
      {isError && (
        <div style={{ marginTop: 6 }}>
          <Space size={8}>
            <Typography.Text type="danger" style={{ fontSize: 12 }}>
              {(error as Error)?.message || "群组列表加载失败，已保留当前已选项"}
            </Typography.Text>
            <Button
              type="link"
              size="small"
              icon={<ReloadOutlined />}
              loading={isFetching}
              onClick={() => refetch()}
              style={{ padding: 0, height: "auto" }}
            >
              重新加载
            </Button>
          </Space>
        </div>
      )}
    </div>
  );
}
