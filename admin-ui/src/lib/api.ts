const TOKEN_KEY = 'diesel_admin_token';

export interface Metrics {
  queriesTotal: number;
  qps: number;
  latency: { p50Ms: number; p99Ms: number };
  activeConnections: number;
  uptimeSeconds: number;
}

export interface ColumnInfo {
  name: string;
  type: string;
  primaryKey: boolean;
  nullable: boolean;
}

export interface IndexInfo {
  name: string;
  type: string;
  columns: string[];
  unique: boolean;
}

export interface ForeignKeyInfo {
  name: string;
  column: string;
  parentTable: string;
  parentColumn: string;
  onDelete: string;
  onUpdate: string;
}

export interface TableSchema {
  table: string;
  columns: ColumnInfo[];
  indexes: IndexInfo[];
  foreignKeys: ForeignKeyInfo[];
}

export interface Session {
  token: string;
  userName: string;
  mustChangePassword: boolean;
  roles: string[];
}

export interface TablesResponse {
  tables: string[];
}

export interface QueryResult {
  status: 'rows' | 'scalar' | 'ok';
  columns: string[];
  rows: unknown[][];
  rowCount: number;
  durationMs: number;
  error?: string;
}

export interface PlanNode {
  type: string;
  label: string;
  cardinality?: number;
  cost?: number;
  children: PlanNode[];
}

export interface ExplainResult {
  tree: PlanNode;
  text: string;
  nodeCount: number;
  durationMs: number;
  error?: string;
}

export interface HistoryEntry {
  type: string;
  sql: string;
  status: string;
  rowCount: number;
  durationMs: number;
  timestamp: string;
}

export interface HistoryResponse {
  entries: HistoryEntry[];
  count: number;
}

export interface SqlSuggestions {
  tables: string[];
  columnsByTable: Record<string, string[]>;
}

export interface AdminUser {
  name: string;
  createdAt: string;
  roles: string[];
}

export interface AdminRole {
  name: string;
  bypassRls: boolean;
}

export interface UsersResponse {
  users: AdminUser[];
  roles: AdminRole[];
}

export interface BackupStatus {
  status: 'IDLE' | 'RUNNING' | 'SUCCESS' | 'FAILED';
  progress: string | null;
  backupDir: string | null;
  startedAt: string | null;
  finishedAt: string | null;
  steps: string[];
  error?: string;
}

export interface ReplicationStatus {
  role: string;
  syncMode: string;
  connected: boolean;
  lagMs: number;
  lagBytes: number;
  appliedLsn: number;
  receivedEntries: number;
}

export interface TraceEntry {
  traceId: string;
  method: string;
  path: string;
  status: number;
  durationMs: number;
  timestamp: string;
}

export interface TracesResponse {
  traces: TraceEntry[];
  count: number;
}

export class ApiError extends Error {
  readonly status: number;
  readonly redirectTo?: string;

  constructor(status: number, message: string, redirectTo?: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.redirectTo = redirectTo;
  }
}

function currentToken(): string | null {
  if (typeof window === 'undefined') {
    return null;
  }
  return window.localStorage.getItem(TOKEN_KEY);
}

export function isAuthenticated(): boolean {
  return currentToken() !== null;
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers: Record<string, string> = { ...(init.headers as Record<string, string> | undefined) };
  if (init.body) {
    headers['Content-Type'] = 'application/json';
  }
  const token = currentToken();
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }
  const response = await fetch(`/api${path}`, { ...init, headers });
  if (response.status === 401 && typeof window !== 'undefined'
      && window.location.pathname !== '/login') {
    window.location.assign('/login');
  }
  if (!response.ok) {
    const payload = await response.json().catch(() => ({}));
    throw new ApiError(response.status, payload.error || `HTTP ${response.status}`, payload.redirectTo);
  }
  return (await response.json()) as T;
}

export function getMetrics(): Promise<Metrics> {
  return request<Metrics>('/metrics');
}

export async function login(userName: string, password: string): Promise<Session> {
  const session = await request<Session>('/login', {
    method: 'POST',
    body: JSON.stringify({ username: userName, password }),
  });
  if (typeof window !== 'undefined') {
    window.localStorage.setItem(TOKEN_KEY, session.token);
  }
  return session;
}

export function getTables(): Promise<string[]> {
  return request<TablesResponse>('/tables').then((body) => body.tables);
}

export function getSchema(table: string): Promise<TableSchema> {
  return request<TableSchema>(`/schema?table=${encodeURIComponent(table)}`);
}

export async function logout(): Promise<void> {
  if (currentToken()) {
    await request('/logout', { method: 'POST' }).catch(() => undefined);
  }
  if (typeof window !== 'undefined') {
    window.localStorage.removeItem(TOKEN_KEY);
    window.location.assign('/login');
  }
}

export function executeQuery(sql: string): Promise<QueryResult> {
  return request<QueryResult>('/query', { method: 'POST', body: JSON.stringify({ sql }) });
}

export function explainQuery(sql: string): Promise<ExplainResult> {
  return request<ExplainResult>('/explain', { method: 'POST', body: JSON.stringify({ sql }) });
}

export function getHistory(): Promise<HistoryResponse> {
  return request<HistoryResponse>('/history');
}

export async function getSuggestions(): Promise<SqlSuggestions> {
  const tables = await getTables();
  const columnsByTable: Record<string, string[]> = {};
  for (const table of tables) {
    const schema = await getSchema(table);
    columnsByTable[table] = schema.columns.map((column) => column.name);
  }
  return { tables, columnsByTable };
}

export function getUsers(): Promise<UsersResponse> {
  return request<UsersResponse>('/users');
}

export function createUser(name: string, password: string, roles: string): Promise<AdminUser> {
  return request<AdminUser>('/users', {
    method: 'POST',
    body: JSON.stringify({ name, password, roles }),
  });
}

export function deleteUser(name: string): Promise<{ ok: boolean; name: string }> {
  return request<{ ok: boolean; name: string }>(`/users?name=${encodeURIComponent(name)}`, {
    method: 'DELETE',
  });
}

export function createRole(name: string): Promise<{ ok: boolean; name: string }> {
  return request<{ ok: boolean; name: string }>('/roles', {
    method: 'POST',
    body: JSON.stringify({ name }),
  });
}

export function deleteRole(name: string): Promise<{ ok: boolean; name: string }> {
  return request<{ ok: boolean; name: string }>(`/roles?name=${encodeURIComponent(name)}`, {
    method: 'DELETE',
  });
}

export function startBackup(dir?: string): Promise<BackupStatus> {
  return request<BackupStatus>('/backup', {
    method: 'POST',
    body: JSON.stringify({ dir: dir ?? '' }),
  });
}

export function getBackupStatus(): Promise<BackupStatus> {
  return request<BackupStatus>('/backup');
}

export function getReplication(): Promise<ReplicationStatus> {
  return request<ReplicationStatus>('/replication');
}

export function getTraces(): Promise<TracesResponse> {
  return request<TracesResponse>('/traces');
}
