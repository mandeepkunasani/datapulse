import { ReactNode, useState } from "react";
import { NavLink, Navigate, Outlet, useLocation } from "react-router-dom";
import { LogOut, Menu, X } from "lucide-react";
import { useAuth } from "../lib/auth";
import { Spinner } from "./ui";

export type NavItem = { to: string; label: string; icon: ReactNode; roles?: string[] };
export type NavGroup = { title?: string; items: NavItem[] };

export function Shell({ appName, tagline, logo, groups, footer, headerExtra }: { appName: string; tagline?: string; logo: ReactNode; groups: NavGroup[]; footer?: ReactNode; headerExtra?: ReactNode }) {
  const { user, ready, logout } = useAuth();
  const [open, setOpen] = useState(false);
  const loc = useLocation();
  if (!ready) return <Spinner label="Starting…" />;
  if (!user) return <Navigate to="/login" state={{ from: loc.pathname }} replace />;

  const nav = (
    <nav className="flex flex-col gap-5 px-3 py-4" aria-label="Main">
      {groups.map((g, gi) => {
        const items = g.items.filter((i) => !i.roles || i.roles.includes(user.role));
        if (!items.length) return null;
        return (
          <div key={gi}>
            {g.title && <div className="mb-1 px-2 text-[11px] font-semibold uppercase tracking-wider text-slate-400">{g.title}</div>}
            <ul className="flex flex-col gap-0.5">
              {items.map((i) => (
                <li key={i.to}>
                  <NavLink
                    to={i.to}
                    end={i.to === "/"}
                    onClick={() => setOpen(false)}
                    className={({ isActive }) => `flex items-center gap-2.5 rounded-lg px-2 py-1.5 text-sm ${isActive ? "bg-brand-50 font-medium text-brand-700" : "text-slate-600 hover:bg-slate-100"}`}
                  >
                    <span className="h-4 w-4 shrink-0 [&>svg]:h-4 [&>svg]:w-4">{i.icon}</span>
                    {i.label}
                  </NavLink>
                </li>
              ))}
            </ul>
          </div>
        );
      })}
    </nav>
  );

  return (
    <div className="flex min-h-screen bg-slate-50">
      <aside className={`fixed inset-y-0 left-0 z-40 w-60 transform overflow-y-auto border-r border-slate-200 bg-white transition lg:static lg:translate-x-0 ${open ? "translate-x-0" : "-translate-x-full"}`}>
        <div className="flex items-center gap-2 border-b border-slate-100 px-4 py-4">
          <div className="flex h-8 w-8 items-center justify-center rounded-lg bg-brand-600 text-white">{logo}</div>
          <div>
            <div className="text-sm font-semibold text-slate-900">{appName}</div>
            {tagline && <div className="text-[11px] text-slate-500">{tagline}</div>}
          </div>
          <button className="ml-auto lg:hidden" onClick={() => setOpen(false)} aria-label="Close menu"><X className="h-4 w-4" /></button>
        </div>
        {nav}
        {footer && <div className="px-5 pb-4 text-[11px] text-slate-400">{footer}</div>}
      </aside>
      {open && <div className="fixed inset-0 z-30 bg-slate-900/30 lg:hidden" onClick={() => setOpen(false)} />}
      <div className="flex min-w-0 flex-1 flex-col">
        <header className="sticky top-0 z-20 flex items-center gap-3 border-b border-slate-200 bg-white/90 px-4 py-2.5 backdrop-blur">
          <button className="lg:hidden" onClick={() => setOpen(true)} aria-label="Open menu"><Menu className="h-5 w-5" /></button>
          {headerExtra}
          <div className="flex-1" />
          <div className="text-right text-xs">
            <div className="font-medium text-slate-800">{user.full_name}</div>
            <div className="text-slate-500">{user.email} · {user.role.replace(/_/g, " ")}</div>
          </div>
          <button onClick={logout} className="rounded-lg p-2 text-slate-500 hover:bg-slate-100" title="Sign out" aria-label="Sign out"><LogOut className="h-4 w-4" /></button>
        </header>
        <main className="mx-auto w-full max-w-7xl flex-1 p-4 md:p-6"><Outlet /></main>
      </div>
    </div>
  );
}
