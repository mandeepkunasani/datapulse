"""Auth (JWT + rotating refresh tokens), workspace-scoped RBAC, secret encryption and audit logging."""
import base64
import hashlib
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import bcrypt
from cryptography.fernet import Fernet
from fastapi import Depends, Header, HTTPException, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError, jwt
from sqlalchemy import select
from sqlalchemy.orm import Session

from .config import get_settings
from .db import get_db
from .models import AuditLog, Membership, RefreshToken, User, Workspace

settings = get_settings()
bearer = HTTPBearer(auto_error=False)

# Workspace roles, weakest to strongest
ROLE_RANK = {"viewer": 0, "analyst": 1, "engineer": 2, "owner": 3}


def hash_password(pw: str) -> str:
    return bcrypt.hashpw(pw.encode(), bcrypt.gensalt(rounds=12)).decode()


def verify_password(pw: str, hashed: str) -> bool:
    try:
        return bcrypt.checkpw(pw.encode(), hashed.encode())
    except ValueError:
        return False


def _now():
    return datetime.now(timezone.utc)


def create_access_token(user: User) -> str:
    return jwt.encode({"sub": str(user.id), "type": "access", "exp": _now() + timedelta(minutes=settings.access_token_minutes)}, settings.jwt_secret, settings.jwt_algorithm)


def create_refresh_token(db: Session, user: User) -> str:
    jti = uuid.uuid4().hex
    exp = _now() + timedelta(days=settings.refresh_token_days)
    db.add(RefreshToken(user_id=user.id, jti=jti, expires_at=exp.replace(tzinfo=None)))
    db.commit()
    return jwt.encode({"sub": str(user.id), "jti": jti, "type": "refresh", "exp": exp}, settings.jwt_secret, settings.jwt_algorithm)


def decode_token(token: str, kind: str) -> dict:
    try:
        data = jwt.decode(token, settings.jwt_secret, algorithms=[settings.jwt_algorithm])
    except JWTError:
        raise HTTPException(401, "Invalid or expired token")
    if data.get("type") != kind:
        raise HTTPException(401, "Wrong token type")
    return data


def get_current_user(creds: HTTPAuthorizationCredentials | None = Depends(bearer), db: Session = Depends(get_db)) -> User:
    if not creds:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Not authenticated")
    data = decode_token(creds.credentials, "access")
    user = db.get(User, int(data["sub"]))
    if not user or not user.is_active:
        raise HTTPException(401, "User inactive")
    return user


@dataclass
class Ctx:
    """Request context: the user acting inside one workspace with one role."""
    user: User
    workspace: Workspace
    role: str

    @property
    def ws_id(self) -> int:
        return self.workspace.id

    def require(self, min_role: str):
        if ROLE_RANK[self.role] < ROLE_RANK[min_role]:
            raise HTTPException(403, f"Requires workspace role '{min_role}' or higher (you are '{self.role}')")


def get_ctx(x_workspace_id: int | None = Header(default=None), user: User = Depends(get_current_user), db: Session = Depends(get_db)) -> Ctx:
    q = select(Membership).where(Membership.user_id == user.id)
    if x_workspace_id:
        q = q.where(Membership.workspace_id == x_workspace_id)
    m = db.scalars(q.order_by(Membership.workspace_id)).first()
    if not m:
        if user.is_superadmin and x_workspace_id and (ws := db.get(Workspace, x_workspace_id)):
            return Ctx(user, ws, "owner")
        raise HTTPException(403, "You are not a member of this workspace")
    return Ctx(user, db.get(Workspace, m.workspace_id), m.role)


def role(min_role: str):
    def dep(ctx: Ctx = Depends(get_ctx)) -> Ctx:
        ctx.require(min_role)
        return ctx
    return dep


VIEWER, ANALYST, ENGINEER, OWNER = role("viewer"), role("analyst"), role("engineer"), role("owner")


def require_service(authorization: str | None = Header(default=None)):
    """Machine-to-machine auth for Airflow tasks."""
    if authorization != f"Bearer {settings.service_token}":
        raise HTTPException(401, "Invalid service token")


def _fernet() -> Fernet:
    key = settings.fernet_key or base64.urlsafe_b64encode(hashlib.sha256(settings.jwt_secret.encode()).digest()).decode()
    return Fernet(key.encode())


def encrypt_json(d: dict) -> str:
    return _fernet().encrypt(json.dumps(d).encode()).decode()


def decrypt_json(s: str | None) -> dict:
    return json.loads(_fernet().decrypt(s.encode())) if s else {}


SECRET_HINTS = ("password", "secret", "token", "api_key", "apikey", "authorization", "access_key")


def redact(obj):
    """Recursively mask anything that looks like a credential (used for logs and responses)."""
    if isinstance(obj, dict):
        return {k: ("••••••" if any(h in k.lower() for h in SECRET_HINTS) and v else redact(v)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact(x) for x in obj]
    return obj


def audit(db: Session, ctx_or_user, action: str, entity: str | None = None, details: dict | None = None):
    user = ctx_or_user.user if isinstance(ctx_or_user, Ctx) else ctx_or_user
    ws = ctx_or_user.ws_id if isinstance(ctx_or_user, Ctx) else None
    db.add(AuditLog(workspace_id=ws, user_id=user.id if user else None, action=action, entity=entity, details=redact(details) if details else None))
    db.commit()
