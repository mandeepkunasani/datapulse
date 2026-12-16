from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import get_db
from ..infra import client_key, rate_limit
from ..models import Membership, RefreshToken, User, Workspace
from ..security import (OWNER, ROLE_RANK, Ctx, audit, create_access_token, create_refresh_token, decode_token, get_current_user, hash_password,
                        verify_password)

router = APIRouter(tags=["auth & workspaces"])
settings = get_settings()
EMAIL = r"^[^@\s]+@[^@\s]+\.[A-Za-z0-9-]+$"


class LoginIn(BaseModel):
    email: str = Field(pattern=EMAIL)
    password: str


class RefreshIn(BaseModel):
    refresh_token: str | None = None


@router.post("/auth/login")
def login(body: LoginIn, request: Request, db: Session = Depends(get_db)):
    rate_limit(f"login:{client_key(request)}", settings.auth_rate_limit_per_minute)
    u = db.scalar(select(User).where(User.email == body.email.lower()))
    if not u or not u.is_active or not verify_password(body.password, u.hashed_password):
        audit(db, None, "auth.login_failed", None, {"email": body.email})
        raise HTTPException(401, "Invalid email or password")
    audit(db, u, "auth.login", f"user:{u.id}")
    return {"access_token": create_access_token(u), "refresh_token": create_refresh_token(db, u), "token_type": "bearer"}


@router.post("/auth/refresh")
def refresh(body: RefreshIn, db: Session = Depends(get_db)):
    if not body.refresh_token:
        raise HTTPException(401, "Missing refresh token")
    data = decode_token(body.refresh_token, "refresh")
    rt = db.scalar(select(RefreshToken).where(RefreshToken.jti == data["jti"]))
    if not rt or rt.revoked or rt.expires_at < datetime.now(timezone.utc).replace(tzinfo=None):
        raise HTTPException(401, "Refresh token revoked or expired")
    rt.revoked = True
    db.commit()
    u = db.get(User, rt.user_id)
    return {"access_token": create_access_token(u), "refresh_token": create_refresh_token(db, u), "token_type": "bearer"}


@router.post("/auth/logout")
def logout(body: RefreshIn, db: Session = Depends(get_db)):
    try:
        if body.refresh_token:
            rt = db.scalar(select(RefreshToken).where(RefreshToken.jti == decode_token(body.refresh_token, "refresh")["jti"]))
            if rt:
                rt.revoked = True
                db.commit()
    except HTTPException:
        pass
    return {"ok": True}


@router.get("/auth/me")
def me(user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    ms = db.execute(select(Membership, Workspace).join(Workspace, Workspace.id == Membership.workspace_id).where(Membership.user_id == user.id).order_by(Workspace.id)).all()
    wss = [{"id": w.id, "name": w.name, "slug": w.slug, "role": m.role} for m, w in ms]
    return {"id": user.id, "email": user.email, "full_name": user.full_name, "is_superadmin": user.is_superadmin,
            "role": wss[0]["role"] if wss else "viewer", "workspaces": wss}


class MemberIn(BaseModel):
    email: str = Field(pattern=EMAIL)
    full_name: str | None = None
    role: str = Field(pattern="^(owner|engineer|analyst|viewer)$")
    password: str | None = Field(default=None, min_length=10)


@router.get("/workspace/members")
def members(ctx: Ctx = Depends(OWNER), db: Session = Depends(get_db)):
    rows = db.execute(select(Membership, User).join(User, User.id == Membership.user_id).where(Membership.workspace_id == ctx.ws_id)).all()
    return [{"user_id": u.id, "email": u.email, "full_name": u.full_name, "role": m.role, "is_active": u.is_active} for m, u in rows]


@router.post("/workspace/members", status_code=201)
def add_member(body: MemberIn, ctx: Ctx = Depends(OWNER), db: Session = Depends(get_db)):
    u = db.scalar(select(User).where(User.email == body.email.lower()))
    if not u:
        if not body.password or not body.full_name:
            raise HTTPException(422, "New users need full_name and a password (10+ chars)")
        u = User(email=body.email.lower(), full_name=body.full_name, hashed_password=hash_password(body.password))
        db.add(u)
        db.flush()
    m = db.scalar(select(Membership).where(Membership.user_id == u.id, Membership.workspace_id == ctx.ws_id))
    if m:
        m.role = body.role
    else:
        db.add(Membership(user_id=u.id, workspace_id=ctx.ws_id, role=body.role))
    db.commit()
    audit(db, ctx, "member.upsert", f"user:{u.id}", {"role": body.role})
    return {"user_id": u.id, "role": body.role}


@router.delete("/workspace/members/{user_id}", status_code=204)
def remove_member(user_id: int, ctx: Ctx = Depends(OWNER), db: Session = Depends(get_db)):
    if user_id == ctx.user.id:
        raise HTTPException(400, "You cannot remove yourself")
    m = db.scalar(select(Membership).where(Membership.user_id == user_id, Membership.workspace_id == ctx.ws_id))
    if m:
        db.delete(m)
        db.commit()
        audit(db, ctx, "member.remove", f"user:{user_id}")
