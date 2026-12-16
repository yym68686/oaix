import {
  CheckIcon,
  CopyIcon,
  ExternalLinkIcon,
  EyeIcon,
  FileJsonIcon,
  FolderOpenIcon,
  Trash2Icon,
  UploadIcon,
  XIcon,
} from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState, type DragEvent } from "react";
import { Alert, AlertDescription, AlertTitle } from "@/registry/default/ui/alert";
import { Badge } from "@/registry/default/ui/badge";
import { Button } from "@/registry/default/ui/button";
import { PageSection, PageSectionAction, PageSectionDescription, PageSectionHeader, PageSectionPanel, PageSectionTitle } from "@/shared/page-section";
import { Dialog, DialogClose, DialogDescription, DialogFooter, DialogHeader, DialogPanel, DialogPopup, DialogTitle } from "@/registry/default/ui/dialog";
import { Input } from "@/registry/default/ui/input";
import { Label } from "@/registry/default/ui/label";
import { Tabs, TabsList, TabsPanel, TabsTab } from "@/registry/default/ui/tabs";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/registry/default/ui/table";
import { Textarea } from "@/registry/default/ui/textarea";
import { cn } from "@/registry/default/lib/utils";
import {
  api,
  isAuthContextPending,
  type ImportBatch,
  type ImportBatchDetail,
  type TokenCounts,
  type TokenItem,
  type TokenPlanCount,
} from "@/lib/api";
import { formatDate, formatNumber } from "@/lib/format";
import {
  errorMessage,
  formatUSDOptional,
  importBatchCancelable,
  importBatchStatusLabel,
  importBatchTotal,
  normalizePlanValue,
  planOptionsWithCounts,
  statusOptionsWithCounts,
  tokenPlanType,
  tokenResetAtLabel,
  tokenStatusOf,
  tokenTitle,
} from "@/shared/domain";
import {
  EmptyState,
  ErrorAlert,
  LoadingRows,
  SelectField,
  TokenConcurrency,
  TokenObservedCost,
  TokenStatusPlan,
  TokenQuotaStrip,
  importBatchBadge,
} from "@/shared/components";
import type { RouteState } from "@/app/router";
import { navigateTo as go } from "@/app/router";
import type { ToastMessage, TokenStatus } from "@/shared/types";

function oauthStateFromURL(value: string): string {
  try {
    return new URL(value).searchParams.get("state") || "";
  } catch {
    return "";
  }
}

function parseOAuthCallbackInput(value: string): { code: string; state: string } {
  const trimmed = value.trim();
  if (!trimmed) {
    return { code: "", state: "" };
  }
  const candidate = trimmed.startsWith("?") ? `http://localhost:1455/auth/callback${trimmed}` : trimmed;
  if (candidate.includes("code=")) {
    try {
      const parsed = new URL(candidate);
      const code = parsed.searchParams.get("code")?.trim() || "";
      const state = parsed.searchParams.get("state")?.trim() || "";
      if (code) {
        return { code, state };
      }
    } catch {
      const code = candidate.match(/[?&]code=([^&]+)/)?.[1] || "";
      const state = candidate.match(/[?&]state=([^&]+)/)?.[1] || "";
      if (code) {
        return {
          code: decodeURIComponent(code).trim(),
          state: decodeURIComponent(state).trim(),
        };
      }
    }
  }
  return { code: trimmed, state: "" };
}

const directoryPickerAttributes = {
  directory: "",
  webkitdirectory: "",
};

function isJSONFile(file: File): boolean {
  return file.name.toLowerCase().endsWith(".json") || file.type === "application/json";
}

function importFileName(file: File): string {
  return file.webkitRelativePath || file.name;
}

type ImportFileCandidate = {
  file: File;
  path: string;
};

function importFileCandidate(file: File, path = importFileName(file)): ImportFileCandidate {
  return { file, path };
}

function importFileCandidateKey(candidate: ImportFileCandidate): string {
  return `${candidate.path}\u0000${candidate.file.size}\u0000${candidate.file.lastModified}`;
}

function readDroppedFileEntry(entry: FileSystemFileEntry, path: string): Promise<ImportFileCandidate> {
  return new Promise((resolve, reject) => {
    entry.file((file) => resolve(importFileCandidate(file, path)), reject);
  });
}

function readDroppedDirectoryEntries(entry: FileSystemDirectoryEntry): Promise<FileSystemEntry[]> {
  const reader = entry.createReader();
  const entries: FileSystemEntry[] = [];
  return new Promise((resolve, reject) => {
    function readNextBatch() {
      reader.readEntries((batch) => {
        if (!batch.length) {
          resolve(entries);
          return;
        }
        entries.push(...batch);
        readNextBatch();
      }, reject);
    }
    readNextBatch();
  });
}

async function collectDroppedEntry(entry: FileSystemEntry, parentPath = ""): Promise<ImportFileCandidate[]> {
  const path = parentPath ? `${parentPath}/${entry.name}` : entry.name;
  if (entry.isFile) {
    return [await readDroppedFileEntry(entry as FileSystemFileEntry, path)];
  }
  if (!entry.isDirectory) {
    return [];
  }
  const children = await readDroppedDirectoryEntries(entry as FileSystemDirectoryEntry);
  children.sort((left, right) => left.name.localeCompare(right.name));
  const files: ImportFileCandidate[] = [];
  for (const child of children) {
    files.push(...(await collectDroppedEntry(child, path)));
  }
  return files;
}

async function collectDroppedImportFiles(dataTransfer: DataTransfer): Promise<ImportFileCandidate[]> {
  const items = Array.from(dataTransfer.items).filter((item) => item.kind === "file");
  if (!items.length) {
    return Array.from(dataTransfer.files).map((file) => importFileCandidate(file));
  }
  const captured: Array<{ candidate: ImportFileCandidate } | { entry: FileSystemEntry }> = [];
  for (const item of items) {
    const entry = typeof item.webkitGetAsEntry === "function" ? item.webkitGetAsEntry() : null;
    if (entry) {
      captured.push({ entry });
      continue;
    }
    const file = item.getAsFile();
    if (file) {
      captured.push({ candidate: importFileCandidate(file) });
    }
  }
  if (!captured.length) {
    return Array.from(dataTransfer.files).map((file) => importFileCandidate(file));
  }
  const files: ImportFileCandidate[] = [];
  for (const item of captured) {
    if ("candidate" in item) {
      files.push(item.candidate);
    } else {
      files.push(...(await collectDroppedEntry(item.entry)));
    }
  }
  return files;
}

function dataTransferHasFiles(dataTransfer: DataTransfer): boolean {
  return (
    Array.from(dataTransfer.types).includes("Files") ||
    Array.from(dataTransfer.items).some((item) => item.kind === "file") ||
    dataTransfer.files.length > 0
  );
}

export function ImportsPage({
  pushToast,
  refreshNonce,
  route,
}: {
  pushToast: (title: string, variant?: ToastMessage["variant"]) => void;
  refreshNonce: number;
  route: RouteState;
}) {
  return <ImportBatchesPage pushToast={pushToast} refreshNonce={refreshNonce} route={route} />;
}

function ImportForm({
  onImported,
  pushToast,
}: {
  onImported?: () => void | Promise<void>;
  pushToast: (title: string, variant?: ToastMessage["variant"]) => void;
}) {
  const [tokenInput, setTokenInput] = useState("");
  const [importSource, setImportSource] = useState<"paste" | "file" | "oauth">("paste");
  const [queuePosition, setQueuePosition] = useState<"front" | "back">("front");
  const [importFeedback, setImportFeedback] = useState("等待导入。");
  const [importBusy, setImportBusy] = useState(false);
  const [selectedFiles, setSelectedFiles] = useState<ImportFileCandidate[]>([]);
  const [fileSelectionSource, setFileSelectionSource] = useState<"files" | "folder" | "drop" | null>(null);
  const [ignoredFileCount, setIgnoredFileCount] = useState(0);
  const [duplicateFileCount, setDuplicateFileCount] = useState(0);
  const [dropBusy, setDropBusy] = useState(false);
  const [fileDragActive, setFileDragActive] = useState(false);
  const [oauthSession, setOAuthSession] = useState<{
    authUrl: string;
    redirectUri?: string;
    sessionId: string;
    state: string;
  } | null>(null);
  const [oauthCallbackInput, setOAuthCallbackInput] = useState("");
  const [oauthCopied, setOAuthCopied] = useState(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const folderInputRef = useRef<HTMLInputElement | null>(null);
  const fileDragDepthRef = useRef(0);
  const fileSelectionBusy = importBusy || dropBusy;

  function changeImportSource(value: unknown) {
    if (value === "paste" || value === "file" || value === "oauth") {
      setImportSource(value);
    }
  }

  function clearFileSelection({ preserveFeedback = false }: { preserveFeedback?: boolean } = {}) {
    setSelectedFiles([]);
    setFileSelectionSource(null);
    setIgnoredFileCount(0);
    setDuplicateFileCount(0);
    if (fileInputRef.current) {
      fileInputRef.current.value = "";
    }
    if (folderInputRef.current) {
      folderInputRef.current.value = "";
    }
    if (!preserveFeedback) {
      setImportFeedback("已清空所选 JSON 文件。");
    }
  }

  function selectImportFileCandidates(source: "files" | "folder" | "drop", candidates: ImportFileCandidate[]) {
    const jsonCandidates = candidates
      .filter((candidate) => isJSONFile(candidate.file))
      .sort((left, right) => left.path.localeCompare(right.path));
    const ignored = candidates.length - jsonCandidates.length;
    const seen = new Set<string>();
    const jsonFiles = jsonCandidates.filter((candidate) => {
      const key = importFileCandidateKey(candidate);
      if (seen.has(key)) {
        return false;
      }
      seen.add(key);
      return true;
    });
    const duplicates = jsonCandidates.length - jsonFiles.length;

    setSelectedFiles(jsonFiles);
    setFileSelectionSource(source);
    setIgnoredFileCount(ignored);
    setDuplicateFileCount(duplicates);
    if (!jsonFiles.length) {
      setImportFeedback(source === "drop" ? "拖入内容中没有 JSON 文件。" : source === "folder" ? "所选文件夹中没有 JSON 文件。" : "请选择至少一个 JSON 文件。");
      return;
    }
    const details = `${ignored ? `，已忽略 ${formatNumber(ignored)} 个非 JSON 文件` : ""}${duplicates ? `，已去重 ${formatNumber(duplicates)} 个重复文件` : ""}`;
    setImportFeedback(
      source === "folder"
        ? `已从文件夹选择 ${formatNumber(jsonFiles.length)} 个 JSON 文件${details}。`
        : source === "drop"
          ? `已拖入 ${formatNumber(jsonFiles.length)} 个 JSON 文件${details}。`
          : `已选择 ${formatNumber(jsonFiles.length)} 个 JSON 文件${details}。`,
    );
  }

  function selectImportFiles(source: "files" | "folder", fileList: FileList | null) {
    selectImportFileCandidates(source, Array.from(fileList || []).map((file) => importFileCandidate(file)));
  }

  function handleFileDragEnter(event: DragEvent<HTMLDivElement>) {
    if (!dataTransferHasFiles(event.dataTransfer)) {
      return;
    }
    event.preventDefault();
    fileDragDepthRef.current += 1;
    if (!fileSelectionBusy) {
      setImportSource("file");
      setFileDragActive(true);
    }
  }

  function handleFileDragOver(event: DragEvent<HTMLDivElement>) {
    if (!dataTransferHasFiles(event.dataTransfer)) {
      return;
    }
    event.preventDefault();
    event.dataTransfer.dropEffect = fileSelectionBusy ? "none" : "copy";
  }

  function handleFileDragLeave(event: DragEvent<HTMLDivElement>) {
    if (fileDragDepthRef.current === 0) {
      return;
    }
    event.preventDefault();
    fileDragDepthRef.current = Math.max(0, fileDragDepthRef.current - 1);
    if (fileDragDepthRef.current === 0) {
      setFileDragActive(false);
    }
  }

  async function handleFileDrop(event: DragEvent<HTMLDivElement>) {
    if (!dataTransferHasFiles(event.dataTransfer)) {
      return;
    }
    event.preventDefault();
    fileDragDepthRef.current = 0;
    setFileDragActive(false);
    if (fileSelectionBusy) {
      return;
    }
    setImportSource("file");
    setDropBusy(true);
    setImportFeedback("正在读取拖入的文件...");
    try {
      const files = await collectDroppedImportFiles(event.dataTransfer);
      selectImportFileCandidates("drop", files);
    } catch (caught) {
      const message = `读取拖入文件失败：${errorMessage(caught)}`;
      setImportFeedback(message);
      pushToast(message, "error");
    } finally {
      setDropBusy(false);
    }
  }

  async function startOAuthImport() {
    setImportBusy(true);
    try {
      setImportFeedback("正在生成 ChatGPT 授权链接...");
      const result = await api.startOpenAIOAuth({
        import_queue_position: queuePosition,
      });
      if (!result.auth_url) {
        throw new Error("授权地址为空");
      }
      const state = oauthStateFromURL(result.auth_url) || result.state || "";
      if (!result.session_id || !state) {
        throw new Error("授权会话缺少 session_id 或 state");
      }
      setOAuthSession({
        authUrl: result.auth_url,
        redirectUri: result.redirect_uri,
        sessionId: result.session_id,
        state,
      });
      setOAuthCallbackInput("");
      setImportFeedback("授权链接已生成。授权完成后粘贴回调 URL 或 code。");
      window.open(result.auth_url, "_blank", "noopener,noreferrer");
    } catch (caught) {
      setImportFeedback(errorMessage(caught));
      pushToast(errorMessage(caught), "error");
    } finally {
      setImportBusy(false);
    }
  }

  async function copyOAuthURL() {
    if (!oauthSession?.authUrl) {
      return;
    }
    try {
      await navigator.clipboard.writeText(oauthSession.authUrl);
      setOAuthCopied(true);
      window.setTimeout(() => setOAuthCopied(false), 1200);
      pushToast("授权链接已复制");
    } catch {
      pushToast("复制失败，请手动复制", "error");
    }
  }

  async function completeOAuthImport() {
    if (!oauthSession) {
      await startOAuthImport();
      return;
    }
    const parsed = parseOAuthCallbackInput(oauthCallbackInput);
    const code = parsed.code || oauthCallbackInput.trim();
    const state = parsed.state || oauthSession.state;
    if (!code || !state) {
      setImportFeedback("请粘贴授权后的回调 URL 或 code。");
      return;
    }
    setImportBusy(true);
    try {
      setImportFeedback("正在兑换 OAuth code 并创建导入批次...");
      const result = await api.exchangeOpenAIOAuth({
        callback_url: oauthCallbackInput.trim(),
        code,
        session_id: oauthSession.sessionId,
        state,
      });
      const jobID = result.job?.id;
      setImportFeedback(jobID ? `OAuth 导入已创建批次 #${jobID}。` : "OAuth 导入已提交。");
      setOAuthSession(null);
      setOAuthCallbackInput("");
      pushToast(jobID ? `OAuth 导入已创建批次 #${jobID}` : "OAuth 导入已提交");
      await onImported?.();
    } catch (caught) {
      setImportFeedback(errorMessage(caught));
      pushToast(errorMessage(caught), "error");
    } finally {
      setImportBusy(false);
    }
  }

  async function importTokens() {
    if (importSource === "oauth") {
      await completeOAuthImport();
      return;
    }
    setImportBusy(true);
    try {
      setImportFeedback("正在解析导入内容...");
      let parsed;
      if (importSource === "file") {
        if (!selectedFiles.length) {
          setImportFeedback("请先多选 JSON 文件或选择一个文件夹。");
          return;
        }
        setImportFeedback(`正在解析 ${formatNumber(selectedFiles.length)} 个 JSON 文件...`);
        const form = new FormData();
        for (const candidate of selectedFiles) {
          form.append("files", candidate.file, candidate.file.name);
        }
        parsed = await api.uploadImport(form);
      } else {
        parsed = await api.parseImport({ text: tokenInput });
      }
      const entries = parsed.items || [];
      if (!entries.length) {
        const rejected = Number(parsed.summary?.rejected_count || 0);
        setImportFeedback(
          rejected > 0 ? `没有可导入的 token；${formatNumber(rejected)} 条凭据缺失或格式不支持。` : "没有可导入的 token。",
        );
        return;
      }
      const fallbackCount = Number(parsed.summary?.access_token_fallback_count || 0);
      const rejectedCount = Number(parsed.summary?.rejected_count || 0);
      const parseNotes = [
        fallbackCount > 0 ? `${formatNumber(fallbackCount)} 条脱敏 refresh 已改用 access token` : "",
        rejectedCount > 0 ? `${formatNumber(rejectedCount)} 条凭据缺失或格式不支持` : "",
      ].filter(Boolean);
      setImportFeedback(
        `正在提交 ${formatNumber(entries.length)} 条 token${parseNotes.length ? `（${parseNotes.join("，")}）` : ""}...`,
      );
      const result = await api.createImportJob({
        import_queue_position: queuePosition,
        tokens: entries,
      });
      const job = (result as any).job || {};
      const summary = (result as any).result || {};
      setImportFeedback(
        job.id
          ? `已提交批次 #${job.id}：共 ${formatNumber(job.total_count || entries.length)} 条${parseNotes.length ? `；${parseNotes.join("，")}` : ""}。`
          : `导入完成：新建 ${formatNumber(summary.created)}，更新 ${formatNumber(summary.updated)}，跳过 ${formatNumber(summary.skipped)}，失败 ${formatNumber(summary.failed)}。`,
      );
      setTokenInput("");
      clearFileSelection({ preserveFeedback: true });
      pushToast("导入任务已提交");
      await onImported?.();
    } catch (caught) {
      setImportFeedback(errorMessage(caught));
      pushToast(errorMessage(caught), "error");
    } finally {
      setImportBusy(false);
    }
  }

  return (
    <div
      className="grid min-w-0 gap-4"
      onDragEnter={handleFileDragEnter}
      onDragLeave={handleFileDragLeave}
      onDragOver={handleFileDragOver}
      onDrop={(event) => void handleFileDrop(event)}
    >
      <Tabs className="min-w-0" onValueChange={changeImportSource} value={importSource}>
        <TabsList className="w-full sm:w-fit">
          <TabsTab className="flex-1 sm:flex-none" value="paste">
            粘贴 Key 数据
          </TabsTab>
          <TabsTab className="flex-1 sm:flex-none" value="file">
            文件 / 文件夹
          </TabsTab>
          <TabsTab className="flex-1 sm:flex-none" value="oauth">
            ChatGPT OAuth
          </TabsTab>
        </TabsList>
        <TabsPanel className="grid min-w-0 gap-2" keepMounted value="paste">
          <Label htmlFor="token-json">粘贴 Key 数据</Label>
          <p className="text-sm text-muted-foreground">
            OpenAI 官方 API Key 每行一个，或使用 <code>{'{"api_key":"sk-proj-…"}'}</code>。调用和测试会按 OpenAI API 用量计费。
          </p>
          <Textarea
            className="block w-full min-w-0 max-w-full overflow-hidden"
            id="token-json"
            onChange={(event) => setTokenInput(event.currentTarget.value)}
            autoComplete="off"
            autoCapitalize="none"
            autoCorrect="off"
            placeholder={'每行粘贴一个 sk-…、access_token、refresh_token 或 account_id,refresh_token。也可粘贴 JSON 或 sub2api 导出数据。'}
            rows={10}
            spellCheck={false}
            value={tokenInput}
            wrap="soft"
          />
        </TabsPanel>
        <TabsPanel className="grid min-w-0 gap-2" keepMounted value="file">
          <Label>选择 JSON 文件或文件夹</Label>
          <p className="text-sm text-muted-foreground">OpenAI 官方密钥支持 api_key 或 OPENAI_API_KEY 字段。调用和测试会按 OpenAI API 用量计费。</p>
          <input
            aria-label="多选 JSON 文件"
            accept=".json,application/json"
            hidden
            id="token-files"
            multiple
            disabled={fileSelectionBusy}
            onChange={(event) => {
              selectImportFiles("files", event.currentTarget.files);
              event.currentTarget.value = "";
            }}
            ref={fileInputRef}
            type="file"
          />
          <input
            {...directoryPickerAttributes}
            aria-label="选择包含 JSON 的文件夹"
            hidden
            id="token-folder"
            multiple
            disabled={fileSelectionBusy}
            onChange={(event) => {
              selectImportFiles("folder", event.currentTarget.files);
              event.currentTarget.value = "";
            }}
            ref={folderInputRef}
            type="file"
          />
          <div
            aria-busy={dropBusy || undefined}
            aria-disabled={fileSelectionBusy || undefined}
            className={cn(
              "grid min-h-28 cursor-pointer place-items-center gap-2 rounded-lg border border-dashed border-input bg-muted/20 p-4 text-center outline-none transition-colors hover:bg-muted/40 focus-visible:border-ring focus-visible:ring-2 focus-visible:ring-ring/24",
              fileDragActive && "border-ring bg-accent ring-2 ring-ring/24",
              fileSelectionBusy && "cursor-not-allowed opacity-64",
            )}
            onClick={() => {
              if (!fileSelectionBusy) {
                fileInputRef.current?.click();
              }
            }}
            onKeyDown={(event) => {
              if (!fileSelectionBusy && (event.key === "Enter" || event.key === " ")) {
                event.preventDefault();
                fileInputRef.current?.click();
              }
            }}
            role="button"
            tabIndex={0}
          >
            <UploadIcon className="size-6 text-muted-foreground" />
            <div className="grid gap-1">
              <p className="font-medium text-sm">拖放 JSON 文件或文件夹到这里</p>
              <p className="text-muted-foreground text-xs">松开鼠标后预览文件，确认无误再开始导入；点击此区域也可多选文件。</p>
            </div>
          </div>
          <div className="grid gap-2 sm:grid-cols-2">
            <Button disabled={fileSelectionBusy} onClick={() => fileInputRef.current?.click()} variant="outline">
              <FileJsonIcon />
              多选 JSON 文件
            </Button>
            <Button disabled={fileSelectionBusy} onClick={() => folderInputRef.current?.click()} variant="outline">
              <FolderOpenIcon />
              选择文件夹
            </Button>
          </div>
          <p className="text-muted-foreground text-xs">
            选择文件夹会递归读取其中的全部 JSON 文件；其他类型文件会被自动忽略。
          </p>
          {selectedFiles.length > 0 && (
            <div className="grid min-w-0 gap-2 rounded-lg border bg-muted/30 p-3">
              <div className="flex min-w-0 items-center justify-between gap-3">
                <div className="min-w-0">
                  <p className="font-medium text-sm">
                    {fileSelectionSource === "folder" ? "文件夹" : fileSelectionSource === "drop" ? "拖入文件" : "多选文件"} · {formatNumber(selectedFiles.length)} 个 JSON
                  </p>
                  {ignoredFileCount > 0 && (
                    <p className="text-muted-foreground text-xs">已忽略 {formatNumber(ignoredFileCount)} 个非 JSON 文件</p>
                  )}
                  {duplicateFileCount > 0 && (
                    <p className="text-muted-foreground text-xs">已去重 {formatNumber(duplicateFileCount)} 个重复文件</p>
                  )}
                </div>
                <Button aria-label="清空已选文件" onClick={() => clearFileSelection()} size="icon-sm" title="清空已选文件" variant="ghost">
                  <XIcon />
                </Button>
              </div>
              <div className="max-h-28 overflow-y-auto rounded-md border bg-background px-3 py-2 text-muted-foreground text-xs oaix-scrollbar">
                {selectedFiles.slice(0, 20).map((candidate, index) => (
                  <div className="truncate" key={`${importFileCandidateKey(candidate)}-${index}`} title={candidate.path}>
                    {candidate.path}
                  </div>
                ))}
                {selectedFiles.length > 20 && <div className="pt-1">另有 {formatNumber(selectedFiles.length - 20)} 个文件</div>}
              </div>
            </div>
          )}
        </TabsPanel>
        <TabsPanel className="grid min-w-0 gap-3" keepMounted value="oauth">
          {oauthSession ? (
            <div className="grid min-w-0 gap-3 rounded-lg border bg-muted/30 p-3">
              <div className="grid min-w-0 gap-2">
                <Label htmlFor="oauth-url">授权链接</Label>
                <div className="flex min-w-0 gap-2">
                  <Input
                    className="min-w-0 flex-1"
                    id="oauth-url"
                    nativeInput
                    readOnly
                    value={oauthSession.authUrl}
                  />
                  <Button onClick={copyOAuthURL} size="icon" title="复制授权链接" variant="outline">
                    {oauthCopied ? <CheckIcon /> : <CopyIcon />}
                  </Button>
                  <Button onClick={() => window.open(oauthSession.authUrl, "_blank", "noopener,noreferrer")} variant="outline">
                    <ExternalLinkIcon />
                    打开
                  </Button>
                </div>
              </div>
              <div className="grid min-w-0 gap-2">
                <Label htmlFor="oauth-callback">回调 URL / code</Label>
                <Textarea
                  className="block w-full min-w-0 max-w-full overflow-hidden"
                  id="oauth-callback"
                  onChange={(event) => setOAuthCallbackInput(event.currentTarget.value)}
                  placeholder="http://localhost:1455/auth/callback?code=...&state=...，或仅粘贴 code"
                  rows={4}
                  spellCheck={false}
                  value={oauthCallbackInput}
                  wrap="soft"
                />
              </div>
              <div className="flex flex-wrap gap-2">
                <Button onClick={() => void startOAuthImport()} variant="outline">
                  重新生成
                </Button>
              </div>
            </div>
          ) : (
            <Alert variant="info">
              <ExternalLinkIcon />
              <AlertTitle>ChatGPT OAuth</AlertTitle>
              <AlertDescription>生成授权链接后，在 ChatGPT 授权页完成登录，再粘贴回调 URL 或 code。</AlertDescription>
            </Alert>
          )}
        </TabsPanel>
      </Tabs>
      <div className="grid min-w-0 gap-2">
        <Label>导入位置</Label>
        <div className="flex rounded-lg bg-muted p-1">
          <Button className="flex-1" onClick={() => setQueuePosition("front")} variant={queuePosition === "front" ? "secondary" : "ghost"}>
            开头
          </Button>
          <Button className="flex-1" onClick={() => setQueuePosition("back")} variant={queuePosition === "back" ? "secondary" : "ghost"}>
            最后
          </Button>
        </div>
      </div>
      <Button
        disabled={
          importBusy ||
          dropBusy ||
          (importSource === "paste" && !tokenInput.trim()) ||
          (importSource === "file" && !selectedFiles.length) ||
          (importSource === "oauth" && Boolean(oauthSession) && !oauthCallbackInput.trim())
        }
        loading={importBusy}
        onClick={() => void importTokens()}
      >
        {importSource === "oauth" && <ExternalLinkIcon />}
        {importSource === "oauth" ? (oauthSession ? "完成 OAuth 导入" : "生成并打开授权链接") : "开始导入"}
      </Button>
      <Alert variant={importFeedback.includes("失败") || importFeedback.includes("错误") ? "error" : "info"}>
        <UploadIcon />
        <AlertTitle>导入状态</AlertTitle>
        <AlertDescription>{importFeedback}</AlertDescription>
      </Alert>
    </div>
  );
}

export function ImportNewDialog({
  onImported,
  onOpenChange,
  open,
  pushToast,
}: {
  onImported: () => void | Promise<void>;
  onOpenChange: (open: boolean) => void;
  open: boolean;
  pushToast: (title: string, variant?: ToastMessage["variant"]) => void;
}) {
  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogPopup className="max-w-[min(48rem,calc(100vw-2rem))]">
        <DialogHeader>
          <DialogTitle className="flex items-center gap-2">
            <UploadIcon className="size-5" />
            导入 Key
          </DialogTitle>
          <DialogDescription>支持 OpenAI 官方 API Key、ChatGPT 令牌和 sub2api Agent Identity，也可使用 ChatGPT OAuth 授权。</DialogDescription>
        </DialogHeader>
        <DialogPanel>
          <ImportForm onImported={onImported} pushToast={pushToast} />
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}

function ImportBatchesPage({
  pushToast,
  refreshNonce,
  route,
}: {
  pushToast: (title: string, variant?: ToastMessage["variant"]) => void;
  refreshNonce: number;
  route: RouteState;
}) {
  const [batches, setBatches] = useState<ImportBatch[]>([]);
  const [detailDialogId, setDetailDialogId] = useState<number | null>(null);
  const [detailStatus, setDetailStatus] = useState<TokenStatus>("all");
  const [detailPlan, setDetailPlan] = useState("all");
  const [importDialogOpen, setImportDialogOpen] = useState(route.key === "import_new");
  const [deleteTarget, setDeleteTarget] = useState<ImportBatch | null>(null);
  const [details, setDetails] = useState<Record<number, ImportBatchDetail>>({});
  const [detailErrors, setDetailErrors] = useState<Record<number, string>>({});
  const [detailLoadingId, setDetailLoadingId] = useState<number | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const handledOAuthResultRef = useRef("");

  const loadBatches = useCallback(async () => {
    if (isAuthContextPending()) {
      return;
    }
    setLoading(true);
    setError("");
    try {
      const payload = await api.importJobs(80);
      setBatches(payload.items || []);
    } catch (caught) {
      setError(errorMessage(caught));
    } finally {
      setLoading(false);
    }
  }, []);

  const loadDetail = useCallback(async (id: number) => {
    setDetailLoadingId(id);
    setDetailErrors((items) => {
      const next = { ...items };
      delete next[id];
      return next;
    });
    try {
      const payload = await api.importJob(id);
      setDetails((items) => ({ ...items, [id]: payload }));
      if (payload.job) {
        setBatches((items) => items.map((job) => (job.id === id ? { ...job, ...payload.job } : job)));
      }
    } catch (caught) {
      setDetailErrors((items) => ({ ...items, [id]: errorMessage(caught) }));
    } finally {
      setDetailLoadingId(null);
    }
  }, []);

  useEffect(() => {
    void loadBatches();
  }, [loadBatches, refreshNonce]);

  useEffect(() => {
    const params = new URLSearchParams(route.search);
    const jobID = params.get("oauth_job");
    const oauthError = params.get("oauth_error");
    if (!jobID && !oauthError) {
      return;
    }
    if (handledOAuthResultRef.current === route.search) {
      return;
    }
    handledOAuthResultRef.current = route.search;
    if (oauthError) {
      pushToast(`OAuth 导入失败：${oauthError}`, "error");
    } else {
      pushToast(`OAuth 导入已创建批次 #${jobID}`);
    }
    void loadBatches();
    go("/imports", { replace: true });
  }, [loadBatches, pushToast, route.search]);

  useEffect(() => {
    if (route.key === "import_new") {
      setImportDialogOpen(true);
    }
  }, [route.key]);

  function changeImportDialogOpen(open: boolean) {
    setImportDialogOpen(open);
    if (!open && route.key === "import_new") {
      go("/imports", { replace: true });
    }
  }

  async function handleImported() {
    await loadBatches();
    setImportDialogOpen(false);
    if (route.key === "import_new") {
      go("/imports", { replace: true });
    }
  }

  async function cancelJob(id: number) {
    await api.cancelImportJob(id);
    pushToast("已发送取消导入请求");
    await loadBatches();
    await loadDetail(id);
  }

  async function deleteJob() {
    if (!deleteTarget) {
      return;
    }
    const id = deleteTarget.id;
    await api.deleteImportJob(id);
    pushToast(`已删除批次 #${id}`);
    setDeleteTarget(null);
    setDetailDialogId((current) => (current === id ? null : current));
    setDetails((items) => {
      const next = { ...items };
      delete next[id];
      return next;
    });
    setDetailErrors((items) => {
      const next = { ...items };
      delete next[id];
      return next;
    });
    await loadBatches();
  }

  function openDetail(job: ImportBatch) {
    setDetailDialogId(job.id);
    setDetailStatus("all");
    setDetailPlan("all");
    if (!details[job.id]) {
      void loadDetail(job.id);
    }
  }

  const detailJob = batches.find((job) => job.id === detailDialogId) || null;

  return (
    <PageSection>
      <PageSectionHeader>
        <PageSectionTitle className="flex items-center gap-2">
          <UploadIcon className="size-5" />
          导入批次
        </PageSectionTitle>
        <PageSectionDescription>查看每次导入的处理结果、平均余额和关联 key。</PageSectionDescription>
        <PageSectionAction>
          <Button onClick={() => setImportDialogOpen(true)} size="sm">
            新导入
          </Button>
        </PageSectionAction>
      </PageSectionHeader>
      <PageSectionPanel>
        {error ? (
          <ErrorAlert title="导入批次载入失败" message={error} />
        ) : (
          <>
            <ImportBatchList
              batches={batches}
              detailLoadingId={detailLoadingId}
              loading={loading && !batches.length}
              onCancel={(id) => void cancelJob(id)}
              onDelete={setDeleteTarget}
              onView={openDetail}
            />
            <ImportBatchDetailDialog
              detail={detailDialogId ? details[detailDialogId] : undefined}
              error={detailDialogId ? detailErrors[detailDialogId] : undefined}
              job={detailJob}
              loading={detailDialogId != null && detailLoadingId === detailDialogId}
              onOpenChange={(open) => {
                if (!open) {
                  setDetailDialogId(null);
                }
              }}
              onPlanChange={setDetailPlan}
              onStatusChange={(value) => setDetailStatus(readTokenStatus(value))}
              plan={detailPlan}
              status={detailStatus}
            />
            <DeleteImportBatchDialog
              onConfirm={() => void deleteJob()}
              onOpenChange={(open) => {
                if (!open) {
                  setDeleteTarget(null);
                }
              }}
              target={deleteTarget}
            />
            <ImportNewDialog
              onImported={handleImported}
              onOpenChange={changeImportDialogOpen}
              open={importDialogOpen}
              pushToast={pushToast}
            />
          </>
        )}
      </PageSectionPanel>
    </PageSection>
  );
}

function ImportBatchList({
  batches,
  detailLoadingId,
  loading,
  onCancel,
  onDelete,
  onView,
}: {
  batches: ImportBatch[];
  detailLoadingId: number | null;
  loading: boolean;
  onCancel: (id: number) => void;
  onDelete: (job: ImportBatch) => void;
  onView: (job: ImportBatch) => void;
}) {
  if (loading) {
    return <LoadingRows />;
  }
  if (!batches.length) {
    return <EmptyState title="暂无导入批次" description="导入任务提交后会在这里出现。" />;
  }
  return (
    <div className="min-w-0 overflow-x-auto rounded-lg border oaix-scrollbar">
      <Table style={{ width: "max(100%, 76rem)" }}>
        <TableHeader>
          <TableRow>
            <TableHead>批次</TableHead>
            <TableHead>状态</TableHead>
            <TableHead>数量</TableHead>
            <TableHead>进度</TableHead>
            <TableHead>变更</TableHead>
            <TableHead>金额</TableHead>
            <TableHead>时间</TableHead>
            <TableHead className="text-right">操作</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {batches.map((job) => {
            const cancelable = importBatchCancelable(job.status);
            const deletable = importBatchDeletable(job.status);
            const errorText = job.last_error || job.error_message || "";
            return (
              <TableRow key={job.id}>
                <TableCell className="min-w-[12rem]">
                  <div className="grid min-w-0 gap-1">
                    <div className="flex min-w-0 items-center gap-2">
                      <strong className="truncate text-sm">导入批次 #{job.id}</strong>
                      <Badge className="shrink-0" size="sm" variant="outline">
                        {job.import_queue_position === "back" ? "最后" : "开头"}
                      </Badge>
                    </div>
                    {errorText && (
                      <span className="min-w-0 truncate text-destructive-foreground text-xs" title={errorText}>
                        {errorText}
                      </span>
                    )}
                  </div>
                </TableCell>
                <TableCell>
                  <div className="flex flex-wrap items-center gap-1.5">
                    <Badge size="sm" variant={importBatchBadge(job.status)}>
                      {importBatchStatusLabel(job.status)}
                    </Badge>
                    {Boolean(job.failed_count) && (
                      <Badge size="sm" variant="error">
                        失败 {formatNumber(job.failed_count)}
                      </Badge>
                    )}
                    {Boolean(job.missing) && (
                      <Badge size="sm" variant="warning">
                        缺失 {formatNumber(job.missing)}
                      </Badge>
                    )}
                  </div>
                </TableCell>
                <TableCell>
                  <div className="grid gap-1 text-xs">
                    <span className="oaix-tabular font-medium">{formatNumber(importBatchTotal(job))} key</span>
                    <span className="oaix-tabular text-muted-foreground">
                      有效 {formatNumber(job.available)} · 冷却 {formatNumber(job.cooling)} · 禁用 {formatNumber(job.disabled)}
                    </span>
                  </div>
                </TableCell>
                <TableCell>
                  <span className="oaix-tabular text-sm">
                    {formatNumber(job.processed_count)} / {formatNumber(job.total_count)}
                  </span>
                </TableCell>
                <TableCell>
                  <span className="oaix-tabular text-muted-foreground text-xs">
                    新 {formatNumber(job.created_count)} · 更 {formatNumber(job.updated_count)} · 跳 {formatNumber(job.skipped_count)}
                  </span>
                </TableCell>
                <TableCell>
                  <div className="grid gap-1 text-xs">
                    <span
                      className="oaix-tabular font-medium"
                      title={`OAIX ${formatUSDOptional(job.local_observed_cost_usd ?? job.observed_cost_usd)} + Sub2API ${formatUSDOptional(job.sub2api_observed_cost_usd)}`}
                    >
                      {formatUSDOptional(job.combined_observed_cost_usd ?? job.observed_cost_usd)}
                    </span>
                    <span className="oaix-tabular text-muted-foreground">
                      平均 {formatUSDOptional(job.average_combined_observed_cost_usd ?? job.average_observed_cost_usd)}
                    </span>
                  </div>
                </TableCell>
                <TableCell>
                  <div className="grid gap-1 text-muted-foreground text-xs">
                    <span className="oaix-tabular">提交 {formatDate(job.submitted_at)}</span>
                    <span className="oaix-tabular">完成 {formatDate(job.finished_at || job.completed_at)}</span>
                  </div>
                </TableCell>
                <TableCell>
                  <div className="flex flex-wrap justify-end gap-1">
                    <Button loading={detailLoadingId === job.id} onClick={() => onView(job)} size="xs" variant="outline">
                      <EyeIcon />
                      查看 Key
                    </Button>
                    {cancelable && (
                      <Button onClick={() => onCancel(job.id)} size="xs" variant="destructive-outline">
                        <Trash2Icon />
                        取消
                      </Button>
                    )}
                    {deletable && (
                      <Button onClick={() => onDelete(job)} size="xs" variant="destructive">
                        <Trash2Icon />
                        删除批次
                      </Button>
                    )}
                  </div>
                </TableCell>
              </TableRow>
            );
          })}
        </TableBody>
      </Table>
    </div>
  );
}

function ImportBatchDetailDialog({
  detail,
  error,
  job,
  loading,
  onOpenChange,
  onPlanChange,
  onStatusChange,
  plan,
  status,
}: {
  detail?: ImportBatchDetail;
  error?: string;
  job: ImportBatch | null;
  loading: boolean;
  onOpenChange: (open: boolean) => void;
  onPlanChange: (plan: string) => void;
  onStatusChange: (status: string) => void;
  plan: string;
  status: TokenStatus;
}) {
  const tokens = detail?.tokens || [];
  const items = detail?.items || [];
  const failedItems = items.filter((item) => item.error_message);
  const statusOptions = useMemo(() => statusOptionsWithCounts(countTokenStatuses(tokens)), [tokens]);
  const planOptions = useMemo(() => planOptionsWithCounts(countTokenPlans(tokens, status)), [status, tokens]);
  const filteredTokens = useMemo(
    () =>
      tokens.filter((token) => {
        const tokenStatus = tokenStatusOf(token);
        const matchesStatus = status === "all" || (status === "available" ? tokenStatus === "active" : tokenStatus === status);
        const matchesPlan = plan === "all" || normalizePlanValue(tokenPlanType(token)) === plan;
        return matchesStatus && matchesPlan;
      }),
    [plan, status, tokens],
  );

  return (
    <Dialog open={Boolean(job)} onOpenChange={onOpenChange}>
      <DialogPopup className="h-[min(84vh,760px)] max-w-[min(112rem,calc(100vw-2rem))]">
        <DialogHeader>
          <DialogTitle>导入批次 Key</DialogTitle>
          <DialogDescription>
            批次 #{job?.id || "-"} · 显示 {formatNumber(filteredTokens.length)} / {formatNumber(tokens.length)} 个 key
          </DialogDescription>
        </DialogHeader>
        <DialogPanel className="flex min-h-0 flex-col gap-4">
          <div className="grid min-w-0 gap-3 md:grid-cols-[minmax(0,1fr)_15rem_15rem]">
            <div className="flex min-w-0 flex-wrap items-end gap-2">
              <Badge size="sm" variant="outline">
                全部 {formatNumber(tokens.length)} key
              </Badge>
              {failedItems.length > 0 && (
                <Badge size="sm" variant="error">
                  失败项 {formatNumber(failedItems.length)}
                </Badge>
              )}
              {job && (
                <Badge size="sm" variant="secondary">
                  {importBatchStatusLabel(job.status)}
                </Badge>
              )}
            </div>
            <SelectField label="状态" onChange={onStatusChange} options={statusOptions} value={status} />
            <SelectField label="计划" onChange={onPlanChange} options={planOptions} value={plan} />
          </div>

          {error ? (
            <ErrorAlert title="批次详情载入失败" message={error} />
          ) : loading && !detail ? (
            <LoadingRows rows={6} />
          ) : !tokens.length && !failedItems.length ? (
            <div className="rounded-lg border border-dashed bg-muted/24 p-4 text-muted-foreground text-sm">这个批次暂时没有可关联的 key 明细。</div>
          ) : filteredTokens.length > 0 ? (
            <div className="max-h-[min(52vh,28rem)] min-w-0 overflow-auto rounded-lg border oaix-scrollbar">
              <Table className="table-fixed" style={{ width: "max(100%, 74rem)" }}>
                <colgroup>
                  <col className="w-[28%]" />
                  <col className="w-[7rem]" />
                  <col className="w-[10rem]" />
                  <col className="w-[10rem]" />
                  <col className="w-[9.5rem]" />
                  <col />
                </colgroup>
                <TableHeader>
                  <TableRow>
                    <TableHead>Key</TableHead>
                    <TableHead>状态</TableHead>
                    <TableHead>额度</TableHead>
                    <TableHead>并发 / 金额</TableHead>
                    <TableHead>最近</TableHead>
                    <TableHead>备注</TableHead>
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {filteredTokens.map((token) => (
                    <ImportBatchTokenRow key={token.id} token={token} />
                  ))}
                </TableBody>
              </Table>
            </div>
          ) : (
            <div className="rounded-lg border border-dashed bg-muted/24 p-4 text-muted-foreground text-sm">当前筛选下没有 key。</div>
          )}

          {failedItems.length > 0 && (
            <div className="grid gap-1.5">
              {failedItems.slice(0, 10).map((item) => (
                <div className="rounded-lg border bg-muted/32 px-2.5 py-2 text-xs" key={item.id}>
                  <div className="flex flex-wrap items-center gap-2">
                    <Badge size="sm" variant="error">
                      #{item.item_index + 1}
                    </Badge>
                    <span className="min-w-0 truncate text-muted-foreground" title={item.error_message || ""}>
                      {item.error_message || "-"}
                    </span>
                  </div>
                </div>
              ))}
            </div>
          )}
        </DialogPanel>
      </DialogPopup>
    </Dialog>
  );
}

function countTokenStatuses(tokens: TokenItem[]): TokenCounts {
  const counts: TokenCounts = { available: 0, cooling: 0, disabled: 0, total: tokens.length };
  for (const token of tokens) {
    const status = tokenStatusOf(token);
    if (status === "active") {
      counts.available = (counts.available || 0) + 1;
    } else if (status === "cooling") {
      counts.cooling = (counts.cooling || 0) + 1;
    } else {
      counts.disabled = (counts.disabled || 0) + 1;
    }
  }
  return counts;
}

function countTokenPlans(tokens: TokenItem[], status: TokenStatus = "all"): TokenPlanCount[] {
  const countByPlan = new Map<string, number>();
  for (const token of tokens) {
    const tokenStatus = tokenStatusOf(token);
    const matchesStatus = status === "all" || (status === "available" ? tokenStatus === "active" : tokenStatus === status);
    if (!matchesStatus) {
      continue;
    }
    const plan = normalizePlanValue(tokenPlanType(token)) || "unknown";
    countByPlan.set(plan, (countByPlan.get(plan) || 0) + 1);
  }
  return Array.from(countByPlan.entries()).map(([plan, count]) => ({
    count,
    label: undefined,
    plan,
  }));
}

function readTokenStatus(value: string): TokenStatus {
  if (value === "all" || value === "cooling" || value === "disabled") {
    return value;
  }
  return "available";
}

function importBatchDeletable(status?: string): boolean {
  return !["queued", "running", "validating", "publishing"].includes(String(status || "").toLowerCase());
}

function DeleteImportBatchDialog({
  onConfirm,
  onOpenChange,
  target,
}: {
  onConfirm: () => void;
  onOpenChange: (open: boolean) => void;
  target: ImportBatch | null;
}) {
  const tokenCount = target ? importBatchTotal(target) : 0;
  return (
    <Dialog open={Boolean(target)} onOpenChange={onOpenChange}>
      <DialogPopup className="sm:max-w-md">
        <DialogHeader>
          <DialogTitle>删除导入批次？</DialogTitle>
          <DialogDescription>
            批次 #{target?.id || "-"} 会被删除，批次内关联的 {formatNumber(tokenCount)} 个 key 也会一起删除。此操作不可撤销。
          </DialogDescription>
        </DialogHeader>
        <DialogFooter>
          <DialogClose render={<Button variant="ghost" />}>取消</DialogClose>
          <Button onClick={onConfirm} variant="destructive">
            <Trash2Icon />
            删除批次和 Key
          </Button>
        </DialogFooter>
      </DialogPopup>
    </Dialog>
  );
}

function ImportBatchTokenRow({ token }: { token: TokenItem }) {
  const status = tokenStatusOf(token);
  const title = tokenTitle(token);
  const planType = tokenPlanType(token);
  const note = token.remark || token.source_file || "-";
  return (
    <TableRow className="h-auto">
      <TableCell className="min-w-0 py-2 align-middle">
        <div className="grid max-h-11 min-w-0 gap-1 overflow-hidden">
          <div className="flex min-w-0 items-center gap-1.5">
            <span className="min-w-0 truncate font-medium" title={title}>
              {title}
            </span>
            <Badge className="shrink-0" size="sm" variant="outline">
              ID {token.id}
            </Badge>
          </div>
          {token.account_id && token.email && (
            <span className="min-w-0 truncate text-muted-foreground text-xs" title={token.account_id}>
              {token.account_id}
            </span>
          )}
        </div>
      </TableCell>
      <TableCell className="py-2 align-middle">
        <TokenStatusPlan plan={planType} status={status} />
      </TableCell>
      <TableCell className="py-2 align-middle">
        <div className="flex max-h-11 flex-wrap items-center gap-1 overflow-hidden text-[11px]">
          <TokenQuotaStrip quota={token.quota} state={token.quota_fetch_state} />
        </div>
      </TableCell>
      <TableCell className="py-2 align-middle">
        <div className="flex max-h-11 flex-wrap items-center gap-1 overflow-hidden text-[11px]">
          <TokenConcurrency fallbackCap={Number(token.active_stream_cap || 0)} item={token} />
          <TokenObservedCost
            value={token.combined_observed_cost_usd ?? token.observed_cost_usd}
            local={token.local_observed_cost_usd ?? token.observed_cost_usd}
            remote={token.sub2api_observed_cost_usd}
            stale={token.sub2api_usage_stale}
            syncedAt={token.sub2api_usage_synced_at}
          />
        </div>
      </TableCell>
      <TableCell className="py-2 align-middle">
        <div className="grid max-h-10 gap-1 overflow-hidden text-muted-foreground text-xs">
          <span className="oaix-tabular" title={formatDate(token.last_used_at)}>
            最近 {formatDate(token.last_used_at)}
          </span>
          <span className="oaix-tabular" title={tokenResetAtLabel(token)}>
            重置 {tokenResetAtLabel(token)}
          </span>
        </div>
      </TableCell>
      <TableCell className="py-2 align-top">
        <span className="block min-w-0 whitespace-pre-wrap break-words text-muted-foreground text-xs leading-relaxed [overflow-wrap:anywhere]" title={note}>
          {note}
        </span>
      </TableCell>
    </TableRow>
  );
}
