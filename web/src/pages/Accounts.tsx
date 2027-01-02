import { useMemo, useRef, useState } from "react";
import { PageHeader } from "../components/PageHeader";
import {
  Alert,
  AutoComplete,
  Button,
  Dropdown,
  Form,
  Input,
  Modal,
  Select,
  Space,
  Switch,
  Table,
  Tag,
  Tooltip,
  Typography,
  message,
} from "antd";
import type { MenuProps } from "antd";
import type { ColumnsType } from "antd/es/table";
import {
  DeleteOutlined,
  DownOutlined,
  LockOutlined,
  PlusOutlined,
  ReloadOutlined,
  SearchOutlined,
  SyncOutlined,
  UnlockOutlined,
} from "@ant-design/icons";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import dayjs from "dayjs";
import {
  checkStatus,
  createAccount,
  deleteAccount,
  fetchAccounts,
  forceReleaseAccountLock,
  sendCode,
  updateAccount,
  verifyCode,
  type Account,
} from "../api/accounts";
import {
  ACCOUNT_STATUS_LABELS,
  LOCK_HOLDER_TYPE_LABELS,
  getDisplayMeta,
} from "../utils/displayLabels";

type CustomVarRow = { key: string; value: string };

type SectPresetMeta = {
  name: string;
  cultivationBonus: number;
  description: string;
};

const SECT_PRESET_OPTIONS: readonly SectPresetMeta[] = [
  {
    name: "元婴宗",
    cultivationBonus: 55,
    description:
      "修真界顶尖门派之一，实力雄厚，门中元婴修士众多，常为修真界权力中心。",
  },
  {
    name: "魔道血刹宗",
    cultivationBonus: 35,
    description: "以修炼血煞之气闻名的魔道宗门，门人修炼嗜血功法，战力凶悍。",
  },
  {
    name: "天星宗",
    cultivationBonus: 42,
    description:
      "号称以星辰推演大道的宗门，善于占星与演算，门人修炼独特的星辰功法。",
  },
  {
    name: "太一门",
    cultivationBonus: 38,
    description: "修真界一流宗门，门中长老大多神通广大，底蕴深厚。",
  },
  {
    name: "御灵宗",
    cultivationBonus: 45,
    description:
      "以驭兽术著称的宗门，门人善于培养灵兽作战，宗内灵兽种类繁多。",
  },
  {
    name: "凌霄宫",
    cultivationBonus: 62,
    description: "仙风道骨的道门大派，修炼纯正仙道之法，弟子心性清高。",
  },
  {
    name: "合欢宗",
    cultivationBonus: 50,
    description:
      "天南魔道六宗之首，以双修采补立宗。弟子可开炉鼎阁（.物色 .摄魂 .采补），修合欢真经九层；魔气过盛会上魔修榜被正道围剿。.合欢帮助 看玩法。",
  },
  {
    name: "阴罗宗",
    cultivationBonus: 38,
    description: "以煞气为根基的魔道势力，修士常以残忍功法迅速提升实力。",
  },
  {
    name: "星宫",
    cultivationBonus: 35,
    description: "神秘的女修宗门，弟子清一色皆为女修，修炼星辰玄功。",
  },
  {
    name: "黄枫谷",
    cultivationBonus: 25,
    description:
      "韩立早期加入的小型宗门，门人以勤修苦练著称，资源有限但氛围和谐。",
  },
  {
    name: "落云宗",
    cultivationBonus: 62,
    description:
      "落云宗是天南地区云梦山脉三大宗门之一，以炼制定灵丹闻名。该宗门招收弟子门槛低但缺乏顶尖战力，在韩立加入后，凭借其实力和资源改造，成为天南第一大宗门。",
  },
  {
    name: "慕兰",
    cultivationBonus: 42,
    description:
      "草原法士之盟。慕兰人重法术而轻法宝，法士吟唱长咒、威能惊人，却须护卫拼死护法；弟子以咒歌、护法与图腾分工立身。",
  },
];

const SECT_PRESET_MAP = new Map<string, SectPresetMeta>(
  SECT_PRESET_OPTIONS.map((item) => [item.name, item])
);

const RESERVED_CUSTOM_VAR_KEYS = new Set<string>(["elements", "sect"]);
const SECT_FILTER_EMPTY = "empty";
const SECT_FILTER_VALUE_PREFIX = "sect:";

function encodeSectFilterValue(sect: string): string {
  return `${SECT_FILTER_VALUE_PREFIX}${sect}`;
}

function decodeSectFilterValue(filterVal?: string): string | null {
  if (!filterVal || !filterVal.startsWith(SECT_FILTER_VALUE_PREFIX)) {
    return null;
  }
  return filterVal.slice(SECT_FILTER_VALUE_PREFIX.length);
}

const STATUS_FILTER_OPTIONS = [
  { value: "active_enabled", label: "已启用" },
  { value: "disabled", label: "已停用" },
  { value: "logged_in", label: "已登录正常" },
  { value: "not_logged_in", label: "未登录或待验证" },
  { value: "risk_paused", label: "风控停用" },
  { value: "locked", label: "占用中" },
];

const ELEMENT_OPTIONS = ["金", "木", "水", "火", "土"] as const;
const ELEMENT_OPTION_SET = new Set<string>(ELEMENT_OPTIONS);
const ELEMENT_TAG_COLORS: Record<string, string> = {
  金: "gold",
  木: "green",
  水: "blue",
  火: "volcano",
  土: "orange",
};

function parseElementsValue(raw?: string): {
  known: string[];
  unknown: string[];
  all: string[];
} {
  if (!raw || !raw.trim()) {
    return { known: [], unknown: [], all: [] };
  }
  const seen = new Set<string>();
  const known: string[] = [];
  const unknown: string[] = [];
  const all: string[] = [];
  for (const part of raw.split(/[,，、/\s;；|]+/)) {
    const cleaned = part.trim();
    if (!cleaned || seen.has(cleaned)) continue;
    seen.add(cleaned);
    all.push(cleaned);
    if (ELEMENT_OPTION_SET.has(cleaned)) {
      known.push(cleaned);
    } else {
      unknown.push(cleaned);
    }
  }
  return { known, unknown, all };
}

function normalizeUsernameInput(raw?: string): string | null {
  const cleaned = (raw ?? "").trim().replace(/^@+/, "").trim();
  return cleaned ? cleaned : null;
}

function normalizeSectInput(raw?: string): string {
  return (raw ?? "").trim();
}

function getAccountSect(record: Account): string {
  return normalizeSectInput(record.custom_vars?.sect);
}

function getOtherCustomVarEntries(
  vars?: Record<string, string>
): [string, string][] {
  return Object.entries(vars ?? {}).filter(
    ([key]) => !RESERVED_CUSTOM_VAR_KEYS.has(key.trim())
  );
}

type AccountFormValues = {
  name: string;
  username?: string;
  phone: string;
  tags?: string[];
  sect?: string;
  elements?: string[];
  custom_vars_list?: CustomVarRow[];
  is_active?: boolean;
};

type CreateMutationArgs = {
  payload: Record<string, unknown>;
  sessionId: number;
};

type UpdateMutationArgs = {
  id: number;
  payload: Record<string, unknown>;
  sessionId: number;
};

export function Accounts() {
  const [open, setOpen] = useState(false);
  const [editAccount, setEditAccount] = useState<Account | null>(null);
  const [preservedUnknownElements, setPreservedUnknownElements] = useState<string[]>([]);
  const [codeModal, setCodeModal] = useState<{ id: number; phone?: string } | null>(null);
  const [openActionMenuId, setOpenActionMenuId] = useState<number | null>(null);
  const [confirmOpen, setConfirmOpen] = useState(false);

  const [keyword, setKeyword] = useState("");
  const [sectFilter, setSectFilter] = useState<string | undefined>(undefined);
  const [statusFilter, setStatusFilter] = useState<string | undefined>(undefined);

  const editorSessionRef = useRef(0);
  const [form] = Form.useForm<AccountFormValues>();
  const [codeForm] = Form.useForm();
  const [modal, modalContextHolder] = Modal.useModal();
  const qc = useQueryClient();

  const watchedSect = Form.useWatch("sect", form);
  const matchedSectPreset = SECT_PRESET_MAP.get(normalizeSectInput(watchedSect));

  const pausePolling =
    open || Boolean(codeModal) || openActionMenuId !== null || confirmOpen;

  const { data, isLoading } = useQuery({
    queryKey: ["accounts"],
    queryFn: () => fetchAccounts(0, 200),
    refetchInterval: pausePolling ? false : 5000,
  });

  const createMut = useMutation({
    mutationFn: ({ payload }: CreateMutationArgs) => createAccount(payload),
    onSuccess: (_res, variables) => {
      message.success("账号创建成功");
      qc.invalidateQueries({ queryKey: ["accounts"] });
      if (editorSessionRef.current === variables.sessionId) {
        setOpen(false);
        setPreservedUnknownElements([]);
        form.resetFields();
      }
    },
    onError: (err: Error) => message.error(err.message || "创建账号失败"),
  });

  const updateMut = useMutation({
    mutationFn: ({ id, payload }: UpdateMutationArgs) => updateAccount(id, payload),
    onSuccess: (_res, variables) => {
      message.success("账号更新成功");
      qc.invalidateQueries({ queryKey: ["accounts"] });
      if (editorSessionRef.current === variables.sessionId) {
        setOpen(false);
        setEditAccount(null);
        setPreservedUnknownElements([]);
        form.resetFields();
      }
    },
    onError: (err: Error) => message.error(err.message || "更新账号失败"),
  });

  const deleteMut = useMutation({
    mutationFn: (id: number) => deleteAccount(id),
    onSuccess: () => {
      message.success("账号已删除");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "删除账号失败"),
  });

  const releaseLockMut = useMutation({
    mutationFn: (accountId: number) => forceReleaseAccountLock(accountId),
    onSuccess: (res) => {
      message.success(res.message || "已强制释放互斥锁");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "强制解锁失败"),
  });

  const sendCodeMut = useMutation({
    mutationFn: (id: number) => sendCode(id),
    onSuccess: () => message.success("验证码已发送"),
    onError: (err: Error) => message.error(err.message || "发送验证码失败"),
  });

  const verifyMut = useMutation({
    mutationFn: ({ id, code, password }: { id: number; code: string; password?: string }) =>
      verifyCode(id, code, password),
    onSuccess: (res) => {
      if (res?.need_2fa) {
        message.warning("需要两步验证密码");
      } else {
        message.success("登录成功");
        setCodeModal(null);
        codeForm.resetFields();
        qc.invalidateQueries({ queryKey: ["accounts"] });
      }
    },
    onError: (err: Error) => message.error(err.message || "验证登录失败"),
  });

  const checkStatusMut = useMutation({
    mutationFn: (id: number) => checkStatus(id),
    onSuccess: () => {
      message.success("状态已刷新");
      qc.invalidateQueries({ queryKey: ["accounts"] });
    },
    onError: (err: Error) => message.error(err.message || "检测状态失败"),
  });

  const isSaving = createMut.isPending || updateMut.isPending;

  const onFinish = (vals: AccountFormValues) => {
    if (isSaving) return;
    const customVars: Record<string, string> = {};
    for (const row of vals.custom_vars_list ?? []) {
      const k = (row?.key ?? "").trim();
      if (k && !RESERVED_CUSTOM_VAR_KEYS.has(k)) {
        customVars[k] = String(row?.value ?? "");
      }
    }
    const selectedKnown = ELEMENT_OPTIONS.filter((el) =>
      (vals.elements ?? []).includes(el)
    );
    const mergedElements = Array.from(
      new Set<string>([...selectedKnown, ...preservedUnknownElements])
    );
    if (mergedElements.length > 0) {
      customVars.elements = mergedElements.join(",");
    } else {
      delete customVars.elements;
    }

    const normalizedSect = normalizeSectInput(vals.sect);
    if (normalizedSect) {
      customVars.sect = normalizedSect;
    } else {
      delete customVars.sect;
    }

    const payload: Record<string, unknown> = {
      name: vals.name ?? "",
      username: normalizeUsernameInput(vals.username),
      phone: vals.phone,
      tags: vals.tags ?? [],
      custom_vars: customVars,
    };
    const sessionId = editorSessionRef.current;
    if (editAccount) {
      payload.is_active = vals.is_active ?? true;
      updateMut.mutate({ id: editAccount.id, payload, sessionId });
    } else {
      createMut.mutate({ payload: { ...payload, account_type: "user" }, sessionId });
    }
  };

  const openCreateModal = () => {
    editorSessionRef.current += 1;
    setEditAccount(null);
    setPreservedUnknownElements([]);
    form.resetFields();
    form.setFieldsValue({
      username: "",
      tags: [],
      sect: "",
      elements: [],
      custom_vars_list: [],
      is_active: true,
    });
    setOpen(true);
  };

  const openEditModal = (record: Account) => {
    editorSessionRef.current += 1;
    setOpenActionMenuId(null);
    setEditAccount(record);
    const parsedElements = parseElementsValue(record.custom_vars?.elements);
    setPreservedUnknownElements(parsedElements.unknown);
    const varsList: CustomVarRow[] = getOtherCustomVarEntries(record.custom_vars).map(
      ([key, value]) => ({ key, value: String(value) })
    );
    form.setFieldsValue({
      name: record.name,
      username: record.username ?? "",
      phone: record.phone ?? "",
      tags: record.tags ?? [],
      sect: getAccountSect(record),
      elements: parsedElements.known,
      custom_vars_list: varsList,
      is_active: record.is_active,
    });
    setOpen(true);
  };

  const closeEditorModal = () => {
    if (isSaving) return;
    editorSessionRef.current += 1;
    setOpen(false);
    setEditAccount(null);
    setPreservedUnknownElements([]);
  };

  const openDeleteConfirm = (record: Account) => {
    setOpenActionMenuId(null);
    setConfirmOpen(true);
    const displayName = record.name || record.phone || `#${record.id}`;
    modal.confirm({
      title: `确认删除账号「${displayName}」？`,
      content: "删除后将清理该账号配置与关联会话，操作不可恢复。",
      okText: "确认删除",
      okButtonProps: { danger: true },
      cancelText: "取消",
      centered: true,
      onOk: async () => {
        try {
          await deleteMut.mutateAsync(record.id);
        } finally {
          setConfirmOpen(false);
        }
      },
      onCancel: () => {
        setConfirmOpen(false);
      },
      afterClose: () => {
        setConfirmOpen(false);
      },
    });
  };

  const openForceUnlockConfirm = (record: Account) => {
    setOpenActionMenuId(null);
    setConfirmOpen(true);
    const displayName = record.name || record.phone || `#${record.id}`;
    modal.confirm({
      title: `确认强制释放账号「${displayName}」的互斥锁？`,
      content: "正在执行的协同剧本会在下一步发信前感知失锁并自动中止。",
      okText: "确认解锁",
      okButtonProps: { danger: true },
      cancelText: "取消",
      centered: true,
      onOk: async () => {
        try {
          await releaseLockMut.mutateAsync(record.id);
        } finally {
          setConfirmOpen(false);
        }
      },
      onCancel: () => {
        setConfirmOpen(false);
      },
      afterClose: () => {
        setConfirmOpen(false);
      },
    });
  };

  const rawItems: Account[] = data?.items ?? [];
  const totalCount: number = data?.total ?? rawItems.length;
  const isTruncated = totalCount > rawItems.length;

  const accounts: Account[] = useMemo(
    () => rawItems.filter((item: Account) => item.account_type === "user"),
    [rawItems]
  );

  const disabledAccounts = useMemo(
    () => accounts.filter((a) => !a.is_active),
    [accounts]
  );
  const lockedAccounts = useMemo(
    () => accounts.filter((a) => Boolean(a.active_lock)),
    [accounts]
  );

  const sectAutoCompleteOptions = useMemo(() => {
    const presetOptions = SECT_PRESET_OPTIONS.map((item) => ({
      value: item.name,
      searchText: `${item.name} 修炼加成${item.cultivationBonus}% +${item.cultivationBonus}% ${item.description}`.toLowerCase(),
      label: (
        <div className="accounts-sect-option">
          <div className="accounts-sect-option-top">
            <span style={{ fontWeight: 600, color: "#0f172a" }}>{item.name}</span>
            <Tag color="green" style={{ marginInlineEnd: 0, fontSize: 11 }}>
              修炼加成 +{item.cultivationBonus}%
            </Tag>
          </div>
          <div className="accounts-sect-option-desc" title={item.description}>
            {item.description}
          </div>
        </div>
      ),
    }));

    const customSet = new Set<string>();
    for (const acc of accounts) {
      const sect = getAccountSect(acc);
      if (sect && !SECT_PRESET_MAP.has(sect)) {
        customSet.add(sect);
      }
    }
    const customOptions = Array.from(customSet)
      .sort((a, b) => a.localeCompare(b, "zh-CN"))
      .map((name) => ({
        value: name,
        searchText: `${name} 自定义`.toLowerCase(),
        label: (
          <div className="accounts-sect-option-top">
            <span style={{ fontWeight: 500, color: "#0f172a" }}>{name}</span>
            <Tag style={{ marginInlineEnd: 0, fontSize: 11 }}>自定义</Tag>
          </div>
        ),
      }));

    return [...presetOptions, ...customOptions];
  }, [accounts]);

  const sectFilterOptions = useMemo(() => {
    const counts = new Map<string, number>();
    let emptyCount = 0;
    for (const acc of accounts) {
      const sect = getAccountSect(acc);
      if (!sect) {
        emptyCount += 1;
      } else {
        counts.set(sect, (counts.get(sect) ?? 0) + 1);
      }
    }

    const presetNames = SECT_PRESET_OPTIONS.map((item) => item.name).filter((name) =>
      counts.has(name)
    );
    const customNames = Array.from(counts.keys())
      .filter((name) => !SECT_PRESET_MAP.has(name))
      .sort((a, b) => a.localeCompare(b, "zh-CN"));

    const orderedNames = [...presetNames, ...customNames];
    const selectedSectName = decodeSectFilterValue(sectFilter);
    if (selectedSectName && !counts.has(selectedSectName)) {
      orderedNames.push(selectedSectName);
    }

    const opts: { value: string; label: string }[] = [
      { value: SECT_FILTER_EMPTY, label: `未设置宗门 (${emptyCount})` },
    ];
    for (const name of orderedNames) {
      const count = counts.get(name) ?? 0;
      const preset = SECT_PRESET_MAP.get(name);
      opts.push({
        value: encodeSectFilterValue(name),
        label: preset
          ? `${name} (+${preset.cultivationBonus}%) · ${count}`
          : `${name} · ${count}`,
      });
    }
    return opts;
  }, [accounts, sectFilter]);

  const hasActiveFilters = Boolean(keyword.trim() || sectFilter || statusFilter);

  const filteredAccounts = useMemo(() => {
    const q = keyword.trim().toLowerCase();
    const selectedSectName = decodeSectFilterValue(sectFilter);
    return accounts.filter((acc) => {
      const sect = getAccountSect(acc);
      if (sectFilter === SECT_FILTER_EMPTY) {
        if (sect) return false;
      } else if (selectedSectName !== null) {
        if (sect !== selectedSectName) return false;
      }

      if (statusFilter) {
        if (statusFilter === "active_enabled" && !acc.is_active) return false;
        if (statusFilter === "disabled" && acc.is_active) return false;
        if (statusFilter === "logged_in" && acc.status !== "active") return false;
        if (statusFilter === "not_logged_in" && acc.status === "active") return false;
        if (statusFilter === "risk_paused" && !acc.risk_paused) return false;
        if (statusFilter === "locked" && !acc.active_lock) return false;
      }

      if (q) {
        const cleanedUsername = (acc.username ?? "").trim().replace(/^@+/, "");
        const haystack = [
          acc.name ?? "",
          cleanedUsername ? `@${cleanedUsername}` : "",
          cleanedUsername,
          acc.phone ?? "",
          String(acc.id),
          `#${acc.id}`,
          sect,
          ...(acc.tags ?? []),
        ]
          .join(" ")
          .toLowerCase();
        if (!haystack.includes(q)) return false;
      }
      return true;
    });
  }, [accounts, keyword, sectFilter, statusFilter]);

  const resetFilters = () => {
    setKeyword("");
    setSectFilter(undefined);
    setStatusFilter(undefined);
  };

  const columns: ColumnsType<Account> = [
    {
      title: "账号",
      key: "account",
      width: 220,
      fixed: "left",
      render: (_: unknown, record: Account) => {
        const displayName = record.name?.trim() || "未命名";
        const cleanedUsername = (record.username ?? "").trim().replace(/^@+/, "");
        const subParts: string[] = [];
        if (cleanedUsername) subParts.push(`@${cleanedUsername}`);
        if (record.phone) subParts.push(record.phone);
        const subText = subParts.join(" · ");
        return (
          <div style={{ minWidth: 0 }}>
            <div className="accounts-cell-primary">
              <Tooltip title={displayName}>
                <span className="accounts-cell-name">{displayName}</span>
              </Tooltip>
              <span className="accounts-cell-id">#{record.id}</span>
            </div>
            {subText ? (
              <Tooltip title={subText}>
                <div className="accounts-cell-sub">{subText}</div>
              </Tooltip>
            ) : (
              <div className="accounts-cell-sub">-</div>
            )}
          </div>
        );
      },
    },
    {
      title: "宗门",
      dataIndex: "custom_vars",
      key: "sect",
      width: 115,
      render: (_: Record<string, string> | undefined, record: Account) => {
        const sect = getAccountSect(record);
        if (!sect) {
          return <span style={{ color: "#999" }}>-</span>;
        }
        const preset = SECT_PRESET_MAP.get(sect);
        if (preset) {
          return (
            <Tooltip
              title={
                <div>
                  <div style={{ fontWeight: 600, marginBottom: 4 }}>
                    {preset.name}（修炼加成 +{preset.cultivationBonus}%）
                  </div>
                  <div>{preset.description}</div>
                </div>
              }
            >
              <div style={{ display: "flex", flexDirection: "column", gap: 2 }}>
                <Tag
                  color="geekblue"
                  style={{ marginInlineEnd: 0, width: "fit-content" }}
                >
                  {sect}
                </Tag>
                <span style={{ fontSize: 11, color: "#15803d", lineHeight: 1.25 }}>
                  修炼 +{preset.cultivationBonus}%
                </span>
              </div>
            </Tooltip>
          );
        }
        return (
          <Tooltip title={sect}>
            <Tag
              color="geekblue"
              style={{
                marginInlineEnd: 0,
                maxWidth: 96,
                overflow: "hidden",
                textOverflow: "ellipsis",
                verticalAlign: "bottom",
              }}
            >
              {sect}
            </Tag>
          </Tooltip>
        );
      },
    },
    {
      title: "分组标签",
      dataIndex: "tags",
      key: "tags",
      width: 145,
      render: (tags?: string[]) => {
        if (!tags || tags.length === 0) {
          return <span style={{ color: "#999" }}>-</span>;
        }
        const visibleTags = tags.slice(0, 3);
        const hiddenCount = tags.length - visibleTags.length;
        return (
          <Space size={[4, 4]} wrap>
            {visibleTags.map((t) => (
              <Tag color="blue" key={t} style={{ marginInlineEnd: 0 }}>
                {t}
              </Tag>
            ))}
            {hiddenCount > 0 && (
              <Tooltip title={tags.join("、")}>
                <Tag style={{ marginInlineEnd: 0 }}>+{hiddenCount}</Tag>
              </Tooltip>
            )}
          </Space>
        );
      },
    },
    {
      title: "五行属性",
      dataIndex: "custom_vars",
      key: "elements",
      width: 120,
      render: (vars?: Record<string, string>) => {
        const parsed = parseElementsValue(vars?.elements);
        if (!parsed.all.length) return <span style={{ color: "#999" }}>-</span>;
        return (
          <Space size={[4, 4]} wrap>
            {parsed.all.map((el) => (
              <Tag
                color={ELEMENT_TAG_COLORS[el] ?? "default"}
                key={el}
                style={{ marginInlineEnd: 0 }}
              >
                {el}
              </Tag>
            ))}
          </Space>
        );
      },
    },
    {
      title: "其他变量",
      dataIndex: "custom_vars",
      key: "other_vars",
      width: 100,
      render: (vars?: Record<string, string>) => {
        const entries = getOtherCustomVarEntries(vars);
        if (!entries.length) return <span style={{ color: "#999" }}>-</span>;
        return (
          <Tooltip title={entries.map(([k, v]) => `${k} = ${v}`).join(" | ")}>
            <Tag style={{ marginInlineEnd: 0 }}>{entries.length} 项</Tag>
          </Tooltip>
        );
      },
    },
    {
      title: "登录与启用",
      key: "status",
      width: 145,
      render: (_: unknown, record: Account) => {
        const stMeta = getDisplayMeta(ACCOUNT_STATUS_LABELS, record.status);
        return (
          <Space size={[4, 4]} wrap>
            <Tag color={stMeta.color} style={{ marginInlineEnd: 0 }}>
              {stMeta.label}
            </Tag>
            {record.is_active ? (
              <Tag color="success" style={{ marginInlineEnd: 0 }}>
                已启用
              </Tag>
            ) : (
              <Tooltip title={record.risk_paused_reason || "已停用（风控/手动）"}>
                <Tag color="error" style={{ marginInlineEnd: 0 }}>
                  已停用
                </Tag>
              </Tooltip>
            )}
          </Space>
        );
      },
    },
    {
      title: "占用状态",
      key: "lock",
      width: 145,
      render: (_: unknown, record: Account) => {
        const lock = record.active_lock;
        if (!lock) {
          return (
            <Tag color="default" style={{ marginInlineEnd: 0 }}>
              空闲
            </Tag>
          );
        }
        const holderMeta = getDisplayMeta(
          LOCK_HOLDER_TYPE_LABELS,
          lock.holder_type,
          "purple"
        );
        const lockLabel = `${holderMeta.label} #${lock.holder_id}`;
        return (
          <Space direction="vertical" size={2} style={{ maxWidth: "100%" }}>
            <Tooltip title={lockLabel}>
              <Tag
                icon={<LockOutlined />}
                color={holderMeta.color}
                style={{
                  marginInlineEnd: 0,
                  maxWidth: 129,
                  overflow: "hidden",
                  textOverflow: "ellipsis",
                  verticalAlign: "bottom",
                }}
              >
                {lockLabel}
              </Tag>
            </Tooltip>
            <span style={{ fontSize: 11, color: "#64748b" }}>
              释放 {dayjs(lock.expires_at).format("HH:mm:ss")}
            </span>
          </Space>
        );
      },
    },
    {
      title: "操作",
      key: "actions",
      width: 160,
      fixed: "right",
      render: (_: unknown, record: Account) => {
        const moreItems: MenuProps["items"] = [];
        if (record.active_lock) {
          moreItems.push(
            {
              key: "release-lock",
              label: "强制解锁",
              icon: <UnlockOutlined />,
              danger: true,
              onClick: () => openForceUnlockConfirm(record),
            },
            { type: "divider" }
          );
        }
        moreItems.push(
          {
            key: "check-status",
            label: "检测状态",
            icon: <SyncOutlined />,
            onClick: () => {
              setOpenActionMenuId(null);
              checkStatusMut.mutate(record.id);
            },
          },
          { type: "divider" },
          {
            key: "delete",
            label: "删除账号",
            icon: <DeleteOutlined />,
            danger: true,
            onClick: () => openDeleteConfirm(record),
          }
        );

        return (
          <div className="accounts-action-group">
            <Button
              size="small"
              autoInsertSpace={false}
              className="accounts-action-btn"
              onClick={() => openEditModal(record)}
            >
              编辑
            </Button>
            {record.account_type === "user" && (
              <Button
                size="small"
                autoInsertSpace={false}
                className="accounts-action-btn"
                onClick={() => {
                  setOpenActionMenuId(null);
                  setCodeModal({ id: record.id, phone: record.phone });
                  sendCodeMut.mutate(record.id);
                }}
              >
                登录
              </Button>
            )}
            <Dropdown
              open={openActionMenuId === record.id}
              onOpenChange={(nextOpen) =>
                setOpenActionMenuId(nextOpen ? record.id : null)
              }
              trigger={["click"]}
              placement="bottomRight"
              menu={{ items: moreItems }}
            >
              <Button
                size="small"
                autoInsertSpace={false}
                className="accounts-action-btn"
              >
                更多
                <DownOutlined style={{ fontSize: 10, marginInlineStart: 2 }} />
              </Button>
            </Dropdown>
          </div>
        );
      },
    },
  ];

  return (
    <div className="accounts-page">
      {modalContextHolder}
      <PageHeader
        title="账号管理"
        subtitle="管理用于发送消息的 Telegram 账号、宗门、分组标签与个人参数（可在消息中用 {{account.参数名}} 引用），剧本执行期间自动防冲突保护。"
      />
      {disabledAccounts.length > 0 && (
        <Alert
          type="error"
          showIcon
          style={{ marginBottom: 12 }}
          message={`当前有 ${disabledAccounts.length} 个账号处于停用状态：${disabledAccounts
            .map((a) => a.name || a.phone || `#${a.id}`)
            .join("、")}`}
          description="若因触发反挂机验证自动停用，请先在 Telegram 客户端手动处理验证后再编辑启用账号；关联的单账号日常任务需在「任务管理」中另行点击恢复。"
        />
      )}
      {lockedAccounts.length > 0 && (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 12 }}
          message={`当前有 ${lockedAccounts.length} 个账号正被协同剧本独占锁定（每 5 秒自动刷新）。`}
        />
      )}
      {isTruncated && (
        <Alert
          type="warning"
          showIcon
          style={{ marginBottom: 12 }}
          message={`当前共有 ${totalCount} 个账号，受接口上限限制列表仅展示前 ${rawItems.length} 条，筛选结果可能未包含全部账号。`}
        />
      )}

      <div className="accounts-toolbar">
        <div className="accounts-toolbar-filters">
          <Input
            allowClear
            prefix={<SearchOutlined style={{ color: "#94a3b8" }} />}
            placeholder="搜索名称 / @用户名 / 手机号 / #ID / 宗门 / 标签"
            value={keyword}
            onChange={(e) => setKeyword(e.target.value)}
            style={{ width: 280, maxWidth: "100%" }}
          />
          <Select
            allowClear
            showSearch
            optionFilterProp="label"
            placeholder="按宗门筛选"
            value={sectFilter}
            onChange={(val) => setSectFilter(val)}
            options={sectFilterOptions}
            style={{ width: 195 }}
          />
          <Select
            allowClear
            placeholder="按状态筛选"
            value={statusFilter}
            onChange={(val) => setStatusFilter(val)}
            options={STATUS_FILTER_OPTIONS}
            style={{ width: 145 }}
          />
          <Button
            icon={<ReloadOutlined />}
            onClick={resetFilters}
            disabled={!hasActiveFilters}
          >
            重置
          </Button>
          <Typography.Text type="secondary" style={{ fontSize: 13, whiteSpace: "nowrap" }}>
            {hasActiveFilters
              ? `命中 ${filteredAccounts.length} / ${accounts.length} 个`
              : `共 ${accounts.length} 个账号`}
          </Typography.Text>
        </div>
        <div className="accounts-toolbar-actions">
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={openCreateModal}
          >
            添加发送账号
          </Button>
        </div>
      </div>

      <Table
        rowKey="id"
        size="middle"
        columns={columns}
        dataSource={filteredAccounts}
        loading={isLoading}
        pagination={false}
        scroll={{ x: 1150 }}
        sticky={{ offsetHeader: 56 }}
        locale={{
          emptyText: hasActiveFilters
            ? "没有符合当前筛选条件的账号"
            : "暂无发送账号",
        }}
      />

      <Modal
        title={editAccount ? "编辑发送账号" : "添加发送账号"}
        open={open}
        width={620}
        maskClosable={!isSaving}
        closable={!isSaving}
        cancelButtonProps={{ disabled: isSaving }}
        onCancel={closeEditorModal}
        onOk={() => form.submit()}
        confirmLoading={isSaving}
      >
        <Form form={form} layout="vertical" onFinish={onFinish}>
          <Form.Item name="name" label="名称">
            <Input placeholder="给发送账号起个便于识别的名称" />
          </Form.Item>
          <Form.Item
            name="username"
            label="Telegram 用户名"
            rules={[{ max: 120, message: "用户名最多 120 个字符" }]}
            extra="可选，不需要输入 @（保存时自动去除前导 @）；登录或检测状态时会自动同步刷新。"
          >
            <Input
              allowClear
              placeholder="例如：my_telegram_name（留空则自动同步或为空）"
            />
          </Form.Item>
          <Form.Item
            name="phone"
            label="手机号"
            rules={[{ required: true, message: "请输入手机号" }]}
          >
            <Input placeholder="请输入 Telegram 用户手机号，例如 +8613800000000" />
          </Form.Item>
          <Form.Item
            name="tags"
            label="账号标签（回车添加多个）"
            extra="用于多账号日常任务与协同剧本按标签池动态筛选账号"
          >
            <Select mode="tags" placeholder="例如：大号、挂机号、元婴小号" />
          </Form.Item>

          <Form.Item
            name="sect"
            label="宗门（写入 custom_vars.sect）"
            rules={[{ max: 64, message: "宗门名称最多 64 个字符" }]}
            extra={
              matchedSectPreset ? (
                <div className="accounts-sect-preview">
                  <Space size={8} align="center" style={{ marginBottom: 4 }}>
                    <Tag color="green" style={{ marginInlineEnd: 0 }}>
                      修炼加成 +{matchedSectPreset.cultivationBonus}%
                    </Tag>
                    <span style={{ color: "#64748b" }}>
                      保存纯宗门名至 custom_vars.sect（模板可用 {"{{account.sect}}"} 引用）
                    </span>
                  </Space>
                  <div>{matchedSectPreset.description}</div>
                </div>
              ) : (
                "支持从 12 个宗门预设选择或直接输入自定义宗门，保存为 custom_vars.sect（可在模板中用 {{account.sect}} 引用）。"
              )
            }
          >
            <AutoComplete
              allowClear
              options={sectAutoCompleteOptions}
              placeholder="请选择宗门或直接输入自定义宗门（支持按宗门名/简介搜索）"
              popupMatchSelectWidth={false}
              styles={{ popup: { root: { width: 460, maxWidth: "calc(100vw - 48px)" } } }}
              listHeight={320}
              filterOption={(inputValue, option) => {
                const q = inputValue.trim().toLowerCase();
                if (!q) return true;
                const searchText =
                  typeof option?.searchText === "string"
                    ? option.searchText
                    : String(option?.value ?? "").toLowerCase();
                return searchText.includes(q);
              }}
            />
          </Form.Item>

          <Form.Item
            name="elements"
            label="五行属性（写入 custom_vars.elements）"
            extra="支持单选或多选（如 金 / 金,火），供支持动态属性匹配的协同剧本使用；未配置留空即可。"
          >
            <Select
              mode="multiple"
              allowClear
              placeholder="请选择五行属性（可多选）"
              options={ELEMENT_OPTIONS.map((el) => ({ label: el, value: el }))}
            />
          </Form.Item>
          {preservedUnknownElements.length > 0 && (
            <Alert
              type="info"
              showIcon
              style={{ marginBottom: 16 }}
              message={`保留原有非标准属性值：${preservedUnknownElements.join("、")}`}
              description="仅修改其他字段保存时将自动无损保留；如需移除请点击右侧清除按钮。"
              action={
                <Button
                  size="small"
                  type="link"
                  danger
                  onClick={() => setPreservedUnknownElements([])}
                >
                  清除保留值
                </Button>
              }
            />
          )}

          <Form.List name="custom_vars_list">
            {(fields, { add, remove }) => (
              <div style={{ marginBottom: 16 }}>
                <div
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    marginBottom: 8,
                  }}
                >
                  <span style={{ fontWeight: 500 }}>自定义变量（供 {"{{account.*}}"} 引用）</span>
                  <Button size="small" type="dashed" onClick={() => add({ key: "", value: "" })}>
                    + 添加变量
                  </Button>
                </div>
                {fields.map((field) => (
                  <Space
                    key={field.key}
                    style={{ display: "flex", marginBottom: 8 }}
                    align="baseline"
                  >
                    <Form.Item
                      name={[field.name, "key"]}
                      rules={[
                        { required: true, message: "变量名" },
                        {
                          validator: (_, value) => {
                            const key = String(value ?? "").trim();
                            if (RESERVED_CUSTOM_VAR_KEYS.has(key)) {
                              return Promise.reject(
                                new Error(`「${key}」请使用上方专用字段配置`)
                              );
                            }
                            return Promise.resolve();
                          },
                        },
                      ]}
                      style={{ marginBottom: 0, width: 180 }}
                    >
                      <Input placeholder="变量名（如 realm）" />
                    </Form.Item>
                    <Form.Item
                      name={[field.name, "value"]}
                      style={{ marginBottom: 0, width: 260 }}
                    >
                      <Input placeholder="变量值（如 元婴初期）" />
                    </Form.Item>
                    <Button size="small" danger type="link" onClick={() => remove(field.name)}>
                      删除
                    </Button>
                  </Space>
                ))}
              </div>
            )}
          </Form.List>

          {editAccount && (
            <Form.Item
              name="is_active"
              label="启用账号（允许发送消息）"
              valuePropName="checked"
              extra="反挂机命中后会自动关闭此开关；人工处理完验证后可在此重新开启。"
            >
              <Switch />
            </Form.Item>
          )}
        </Form>
      </Modal>

      <Modal
        title={codeModal?.phone ? `验证登录 - ${codeModal.phone}` : "验证登录"}
        open={!!codeModal}
        onCancel={() => setCodeModal(null)}
        onOk={() => codeForm.submit()}
        confirmLoading={verifyMut.isPending}
      >
        <Form
          form={codeForm}
          layout="vertical"
          onFinish={(vals) => {
            if (codeModal) {
              verifyMut.mutate({ id: codeModal.id, ...vals });
            }
          }}
        >
          <Form.Item
            name="code"
            label="验证码"
            rules={[{ required: true, message: "请输入验证码" }]}
          >
            <Input placeholder="12345" />
          </Form.Item>
          <Form.Item name="password" label="两步验证密码（如已开启）">
            <Input.Password placeholder="未开启两步验证留空即可" />
          </Form.Item>
        </Form>
      </Modal>
    </div>
  );
}
