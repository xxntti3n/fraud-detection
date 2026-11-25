import type {
  Alert,
  EntityType,
  PreviewResponse,
  Rule,
  RuleFormValues,
  RuleMode,
  RuleVersion,
  Traffic,
} from "./types";

export const API_URL = process.env.NEXT_PUBLIC_API_URL ?? "http://localhost:8000";

const TOKEN_KEY = "fraud_token";

export function getToken(): string | null {
  if (typeof window === "undefined") return null;
  try {
    return window.localStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

export function setToken(token: string | null): void {
  try {
    if (token === null) window.localStorage.removeItem(TOKEN_KEY);
    else window.localStorage.setItem(TOKEN_KEY, token);
  } catch {
    // localStorage bị chặn (private mode): trang vẫn chạy, chỉ không nhớ token.
  }
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = "ApiError";
  }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const token = getToken();
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(init.headers as Record<string, string> | undefined),
  };
  if (token !== null) headers.Authorization = `Bearer ${token}`;

  const response = await fetch(`${API_URL}${path}`, { ...init, headers });
  if (!response.ok) {
    let message = response.statusText;
    try {
      const body: unknown = await response.json();
      const detail = (body as { detail?: unknown }).detail;
      message = typeof detail === "string" ? detail : JSON.stringify(detail ?? body);
    } catch {
      // body không phải JSON: giữ statusText
    }
    throw new ApiError(response.status, message);
  }
  if (response.status === 204) return undefined as T;
  return (await response.json()) as T;
}

function post<T>(path: string, payload?: unknown): Promise<T> {
  return request<T>(path, {
    method: "POST",
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
}

export const api = {
  login: (email: string, password: string) =>
    post<{ token: string; role: string; email: string }>("/api/auth/login", {
      email,
      password,
    }),
  entities: () => request<EntityType[]>("/api/entities"),
  rules: () => request<Rule[]>("/api/rules"),
  preview: (form: RuleFormValues) => post<PreviewResponse>("/api/rules/preview", form),
  createRule: (form: RuleFormValues) => post<Rule>("/api/rules", form),
  publish: (id: string) => post<{ flink_job_id: string }>(`/api/rules/${id}/publish`),
  stop: (id: string) => post<{ stopped: number }>(`/api/rules/${id}/stop`),
  setMode: (id: string, mode: RuleMode) =>
    post<Rule>(`/api/rules/${id}/mode`, { mode }),
  versions: (id: string) => request<RuleVersion[]>(`/api/rules/${id}/versions`),
  alerts: (status?: string) =>
    request<Alert[]>(`/api/alerts${status ? `?status=${encodeURIComponent(status)}` : ""}`),
  alert: (verdictId: string) => request<Alert>(`/api/alerts/${encodeURIComponent(verdictId)}`),
  setAlertStatus: (verdictId: string, status: string) =>
    request<{ verdict_id: string; status: string }>(
      `/api/alerts/${encodeURIComponent(verdictId)}`,
      { method: "PATCH", body: JSON.stringify({ status }) },
    ),
  traffic: (minutes = 15) => request<Traffic>(`/api/traffic?minutes=${minutes}`),
};
