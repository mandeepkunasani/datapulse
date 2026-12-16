import { FormEvent, ReactNode, useState } from "react";
import { Navigate, useLocation, useNavigate } from "react-router-dom";
import { useAuth } from "../lib/auth";
import { Button, ErrorBox, Field, inputCls } from "./ui";

export function LoginPage({ appName, tagline, logo, demoAccounts, extra }: { appName: string; tagline: string; logo: ReactNode; demoAccounts: { email: string; password: string; role: string }[]; extra?: ReactNode }) {
  const { login, user } = useAuth();
  const nav = useNavigate();
  const loc = useLocation() as any;
  const [email, setEmail] = useState(demoAccounts[0]?.email || "");
  const [password, setPassword] = useState(demoAccounts[0]?.password || "");
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);
  if (user) return <Navigate to={loc.state?.from || "/"} replace />;

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true); setErr(null);
    try { await login(email, password); nav(loc.state?.from || "/"); }
    catch (e: any) { setErr(e.message); }
    finally { setBusy(false); }
  };

  return (
    <div className="flex min-h-screen items-center justify-center bg-gradient-to-br from-slate-50 to-brand-50 p-4">
      <div className="w-full max-w-md">
        <div className="mb-6 flex items-center gap-3">
          <div className="flex h-10 w-10 items-center justify-center rounded-xl bg-brand-600 text-white">{logo}</div>
          <div>
            <h1 className="text-lg font-semibold text-slate-900">{appName}</h1>
            <p className="text-xs text-slate-500">{tagline}</p>
          </div>
        </div>
        <form onSubmit={submit} className="space-y-4 rounded-xl border border-slate-200 bg-white p-6 shadow-sm">
          <Field label="Email"><input aria-label="Email" className={inputCls} value={email} onChange={(e) => setEmail(e.target.value)} type="email" required /></Field>
          <Field label="Password"><input aria-label="Password" className={inputCls} value={password} onChange={(e) => setPassword(e.target.value)} type="password" required /></Field>
          {err && <ErrorBox error={err} />}
          <Button type="submit" loading={busy} className="w-full">Sign in</Button>
          {extra}
        </form>
        {demoAccounts.length > 0 && (
          <div className="mt-4 rounded-xl border border-slate-200 bg-white p-4 text-xs">
            <div className="mb-2 font-semibold text-slate-700">Demo accounts (seeded, local only)</div>
            <ul className="space-y-1">
              {demoAccounts.map((a) => (
                <li key={a.email}>
                  <button type="button" className="text-left text-brand-700 hover:underline" onClick={() => { setEmail(a.email); setPassword(a.password); }}>
                    {a.email}
                  </button>
                  <span className="text-slate-500"> / {a.password} — {a.role}</span>
                </li>
              ))}
            </ul>
          </div>
        )}
      </div>
    </div>
  );
}
