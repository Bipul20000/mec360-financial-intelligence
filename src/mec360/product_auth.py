"""Local employee identities and revocable sessions for the finance workspace."""

import hashlib
import hmac
import os
import secrets
import sqlite3
import time
from contextlib import closing
from pathlib import Path

ROLES = ("analyst", "reviewer", "manager", "engineer")
SESSION_SECONDS = 8 * 3600
SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
 username TEXT PRIMARY KEY, role TEXT NOT NULL, salt TEXT NOT NULL, password_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
 token_hash TEXT PRIMARY KEY, username TEXT NOT NULL REFERENCES users(username),
 csrf TEXT NOT NULL, expires INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS login_attempts (
 username TEXT PRIMARY KEY, failures INTEGER NOT NULL, blocked_until INTEGER NOT NULL
);
"""


def hashed(password: str, salt: str) -> str:
    return hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt), n=16384, r=8, p=1).hex()


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class Auth:
    def __init__(self, directory: Path):
        self.directory = directory
        self.path = directory / "auth.db"
        self.credentials = directory / "initial-credentials.txt"

    def initialize(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.directory.is_symlink() or self.directory.stat().st_mode & 0o077:
            raise ValueError("product identity directory must be private (0700)")
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        if self.path.stat().st_mode & 0o077 or self.path.stat().st_nlink != 1:
            raise ValueError("unsafe identity database permissions")
        with closing(self.connect()) as db, db:
            db.executescript(SCHEMA)
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT COUNT(*) FROM users").fetchone()[0]:
                return
            values = []
            for role in ROLES:
                password = secrets.token_urlsafe(20)
                salt = secrets.token_hex(16)
                db.execute(
                    "INSERT INTO users VALUES (?,?,?,?)", (role, role, salt, hashed(password, salt))
                )
                values.append(f"{role}: {password}")
            fd = os.open(
                self.credentials, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
            )
            with os.fdopen(fd, "w") as handle:
                handle.write("Local synthetic employee accounts. Do not share.\n")
                handle.write("\n".join(values) + "\n")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def login(self, username: str, password: str) -> tuple[str, str] | None:
        now = int(time.time())
        # Single bounded local throttle prevents unbounded unknown-user rows.
        username = username.strip().lower()
        key = username if username in ROLES else "<unknown>"
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            attempt = db.execute("SELECT * FROM login_attempts WHERE username=?", (key,)).fetchone()
            if attempt and attempt["blocked_until"] > now:
                return None
            user = db.execute("SELECT * FROM users WHERE username=?", (username,)).fetchone()
            candidate = hashed(password, user["salt"] if user else "0" * 32)
            if not user or not hmac.compare_digest(candidate, user["password_hash"]):
                failures = (attempt["failures"] if attempt else 0) + 1
                db.execute(
                    "INSERT INTO login_attempts VALUES (?,?,?) ON CONFLICT(username) "
                    "DO UPDATE SET failures=excluded.failures,blocked_until=excluded.blocked_until",
                    (key, failures, now + 30 if failures >= 5 else 0),
                )
                return None
            db.execute("DELETE FROM login_attempts WHERE username=?", (key,))
            db.execute("DELETE FROM sessions WHERE expires<=?", (now,))
            token, csrf = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
            db.execute(
                "INSERT INTO sessions VALUES (?,?,?,?)",
                (token_hash(token), username, csrf, now + SESSION_SECONDS),
            )
            return token, csrf

    def session(self, token: str) -> dict | None:
        if not token or len(token) > 128:
            return None
        with closing(self.connect()) as db:
            row = db.execute(
                "SELECT u.username,u.role,s.csrf FROM sessions s JOIN users u USING(username) "
                "WHERE token_hash=? AND expires>?",
                (token_hash(token), int(time.time())),
            ).fetchone()
            return dict(row) if row else None

    def logout(self, token: str) -> None:
        with closing(self.connect()) as db, db:
            db.execute("DELETE FROM sessions WHERE token_hash=?", (token_hash(token),))
