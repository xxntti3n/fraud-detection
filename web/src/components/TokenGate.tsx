"use client";

import { useEffect, useState } from "react";

import { api, getToken, setToken } from "@/lib/api";

/** Không có token thì hiện form đăng nhập; token lưu localStorage (chỉ của trình duyệt này). */
export function TokenGate({ children }: { children: React.ReactNode }) {
  const [token, setTokenState] = useState<string | null>(null);
  const [ready, setReady] = useState(false);
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    setTokenState(getToken());
    setReady(true);
  }, []);

  if (!ready) return null;

  if (token !== null) {
    return (
      <>
        <div className="topbar">
          <span className="muted">đã đăng nhập</span>
          <button
            type="button"
            onClick={() => {
              setToken(null);
              setTokenState(null);
            }}
          >
            Đăng xuất
          </button>
        </div>
        {children}
      </>
    );
  }

  return (
    <form
      className="card"
      onSubmit={(event) => {
        event.preventDefault();
        setBusy(true);
        setError(null);
        api
          .login(email, password)
          .then((body) => {
            setToken(body.token);
            setTokenState(body.token);
          })
          .catch((err: Error) => setError(err.message))
          .finally(() => setBusy(false));
      }}
    >
      <h2>Đăng nhập</h2>
      <label>
        Email
        <input
          type="email"
          value={email}
          onChange={(e) => setEmail(e.target.value)}
          required
        />
      </label>
      <label>
        Mật khẩu
        <input
          type="password"
          value={password}
          onChange={(e) => setPassword(e.target.value)}
          required
        />
      </label>
      {error !== null ? <p className="error">{error}</p> : null}
      <button type="submit" disabled={busy}>
        Đăng nhập
      </button>
    </form>
  );
}
