"""Bounded, identity-scoped snapshots of Athena catalog metadata."""

from contextlib import closing, contextmanager
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import sqlite3
import sys
from threading import Lock
from time import time

from botocore.exceptions import BotoCoreError, ClientError

from .connection import AWS_CONFIG, ConnectionSettingsError


DEFAULT_CACHE_MINUTES = 30
MAX_BYTES = 8 * 1024 * 1024
MAX_ENTRIES = 128


def saved_connection_id(params):
    owner = params.get("params", {}).get("connection_id")
    return owner if isinstance(owner, str) and owner.strip() else None


def retention_minutes(value):
    if not isinstance(value, bool):
        try:
            minutes = float(value)
        except (TypeError, ValueError, OverflowError):
            pass
        else:
            if isfinite(minutes * 60) and minutes >= 0:
                return minutes
    raise ConnectionSettingsError("Schema cache retention must be a non-negative number of minutes.")


def default_path():
    if sys.platform == "darwin":
        root = Path.home() / "Library" / "Caches"
    elif sys.platform == "win32":
        root = Path(os.environ.get("LOCALAPPDATA") or Path.home() / "AppData" / "Local")
    else:
        root = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    return root / "tabularis" / "amazon-athena" / "catalog-v1.sqlite3"


class CatalogCache:
    def __init__(self, path=None):
        self.path = Path(path) if path is not None else default_path()
        self.minutes = DEFAULT_CACHE_MINUTES
        self._locks = [Lock() for _ in range(16)]

    @contextmanager
    def _open(self):
        self.path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        if self.path.is_symlink():
            raise OSError("Catalog cache must not be a symbolic link")
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(self.path, flags, 0o600)
        os.close(fd)
        with closing(sqlite3.connect(self.path, timeout=0.25)) as db, db:
            db.execute("PRAGMA secure_delete = ON")
            db.execute("""CREATE TABLE IF NOT EXISTS snapshot (
                owner TEXT NOT NULL, scope TEXT NOT NULL, created REAL NOT NULL,
                expires REAL NOT NULL, payload BLOB NOT NULL, PRIMARY KEY (owner, scope))""")
            db.execute("CREATE TABLE IF NOT EXISTS revision (counter INTEGER NOT NULL)")
            yield db

    @staticmethod
    def _revision(db):
        return db.execute("SELECT COALESCE(MAX(counter), 0) FROM revision").fetchone()[0]

    def clear(self, owner):
        """Clear a saved connection and prevent earlier fetches from repopulating it."""
        if not self.path.exists() and not self.path.is_symlink():
            return
        with self._open() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO revision SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM revision)")
            db.execute("UPDATE revision SET counter = counter + 1")
            db.execute("DELETE FROM snapshot WHERE owner = ?", (owner,))

    def _read(self, owner, scope, minutes):
        now = time()
        try:
            with self._open() as db:
                db.execute("BEGIN")
                revision = self._revision(db)
                row = db.execute("""SELECT payload FROM snapshot WHERE owner = ? AND scope = ?
                    AND created BETWEEN ? AND ? AND expires > ?""",
                                 (owner, scope, now - minutes * 60, now, now)).fetchone()
            return revision, json.loads(row[0]) if row else None
        except (OSError, sqlite3.Error, ValueError):
            return None, None

    def _write(self, owner, scope, revision, minutes, result):
        if revision is None:
            return
        payload = json.dumps(result, ensure_ascii=False).encode()
        if len(payload) > MAX_BYTES:
            return
        now = time()
        try:
            with self._open() as db:
                db.execute("BEGIN IMMEDIATE")
                if revision != self._revision(db):
                    return
                db.execute("DELETE FROM snapshot WHERE expires <= ? OR created > ?", (now, now))
                db.execute("INSERT OR REPLACE INTO snapshot VALUES (?, ?, ?, ?, ?)",
                           (owner, scope, now, now + minutes * 60, payload))
                db.execute("""DELETE FROM snapshot WHERE rowid IN (
                    SELECT rowid FROM (
                        SELECT rowid, ROW_NUMBER() OVER sorted AS n,
                               SUM(length(payload)) OVER sorted AS bytes
                        FROM snapshot WINDOW sorted AS (ORDER BY created DESC, rowid DESC)
                    ) WHERE n > ? OR bytes > ?)""", (MAX_ENTRIES, MAX_BYTES))
        except (OSError, sqlite3.Error):
            pass

    def load(self, owner, connection, destination, fetch, minutes):
        # Use the same frozen credentials for identity verification and the Athena request.
        session = connection.session()
        try:
            provider = session.get_credentials()
            credentials = provider.get_frozen_credentials() if provider else None
        except (BotoCoreError, ClientError):
            credentials = None
        if credentials is None:
            with closing(session.client("athena", config=AWS_CONFIG)) as client:
                return fetch(client)
        signing = {"aws_access_key_id": credentials.access_key,
                   "aws_secret_access_key": credentials.secret_key,
                   "aws_session_token": credentials.token}
        with closing(session.client("athena", config=AWS_CONFIG, **signing)) as client:
            try:
                with closing(session.client("sts", config=AWS_CONFIG, **signing)) as sts:
                    identity = sts.get_caller_identity()
            except (BotoCoreError, ClientError):
                return fetch(client)
            principal = tuple(identity.get(field) for field in ("Account", "Arn", "UserId"))
            if not all(principal):
                return fetch(client)
            # Temporary sessions may have different permissions even for the same caller ARN.
            credential_scope = sha256(json.dumps(
                (credentials.access_key, credentials.token),
            ).encode()).hexdigest()
            scope = sha256(json.dumps(
                (connection.profile, connection.region, principal, credential_scope,
                 client.meta.endpoint_url, destination),
                sort_keys=True,
            ).encode()).hexdigest()
            lock = self._locks[int(scope[:2], 16) % len(self._locks)]
            with lock:
                revision, result = self._read(owner, scope, minutes)
                if result is None:
                    result = fetch(client)
                    self._write(owner, scope, revision, minutes, result)
            return result
