"""Telegram Desktop (TData) importer, extractor, and session converter."""

from __future__ import annotations

import contextlib
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any, Dict, Optional

from pyrogram.storage.sqlite_storage import SCHEMA, SQLiteStorage

from backend.services.telegram.session_importer import insert_session_record

HEX_FOLDER_PATTERN = re.compile(r"^[0-9A-Fa-f]{16}$")


def is_valid_tdata_path(path: Path) -> bool:
    """Check if the given directory contains a valid Telegram Desktop tdata structure.

    Checks if path / 'key_datas' exists or if there is a 16-character hexadecimal subfolder.
    """
    if not isinstance(path, Path):
        path = Path(path)

    if not path.is_dir():
        return False

    if (path / "key_datas").is_file():
        return True

    try:
        for child in path.iterdir():
            if child.is_dir() and HEX_FOLDER_PATTERN.match(child.name):
                return True
    except OSError:
        return False

    return False


def extract_tdata_zip(zip_path: Path, target_dir: Path) -> Path:
    """Extract a ZIP archive containing Telegram Desktop tdata safely,

    defending against Zip Slip directory traversal.
    Returns the path to the tdata directory (flattened if nested inside tdata/).
    """
    target_dir = Path(target_dir).resolve()
    target_dir.mkdir(parents=True, exist_ok=True)

    MAX_TOTAL_UNCOMPRESSED_SIZE = 100 * 1024 * 1024  # 100 MB max uncompressed
    MAX_MEMBER_COUNT = 1000

    with zipfile.ZipFile(zip_path, "r") as zf:
        members = zf.infolist()
        if len(members) > MAX_MEMBER_COUNT:
            raise ValueError(
                f"ZIP archive contains too many files ({len(members)} > {MAX_MEMBER_COUNT})"
            )
        target_dir_resolved = target_dir.resolve()
        total_size = 0
        for member in members:
            # Reject symlinks (0o120000) and device/fifo entries
            mode = (member.external_attr >> 16) & 0o170000
            if mode in (0o120000, 0o020000, 0o060000, 0o010000):
                raise ValueError(
                    f"Zip Slip vulnerability: symlink or device entry prohibited: '{member.filename}'"
                )
            total_size += member.file_size
            if total_size > MAX_TOTAL_UNCOMPRESSED_SIZE:
                raise ValueError(
                    "ZIP uncompressed size exceeds safe limit (decompression bomb protection)"
                )
            member_name = member.filename
            dest_path = (target_dir / member_name).resolve()
            if (
                target_dir_resolved not in dest_path.parents
                and dest_path != target_dir_resolved
            ):
                raise ValueError(
                    f"Zip Slip vulnerability detected: '{member_name}' escapes target directory"
                )
            # Verify parent directory resolution does not escape
            parent_resolved = dest_path.parent.resolve()
            if (
                target_dir_resolved not in parent_resolved.parents
                and parent_resolved != target_dir_resolved
            ):
                raise ValueError(f"Zip Slip parent traversal detected: '{member_name}'")
            zf.extract(member, target_dir)

    nested_tdata = target_dir / "tdata"
    if nested_tdata.is_dir():
        return nested_tdata

    return target_dir


_TDATA_DEPENDENCY_MESSAGE = (
    "TDATA_CONVERTER_UNAVAILABLE: TData converter dependency 'opentele-ng' is "
    "not installed or failed to import (install with "
    '`pip install "tg-signer[tdata]"`)'
)


def _load_tdesktop_class() -> Any:
    """Load ``opentele.td.TDesktop`` lazily.

    ``opentele-ng`` is a pure-Python fork of opentele without the PyQt5
    runtime, so it is safe to use in headless server containers.
    """
    if "opentele" in sys.modules and sys.modules["opentele"] is None:
        raise RuntimeError(_TDATA_DEPENDENCY_MESSAGE)

    try:
        from opentele.td import TDesktop
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:
        raise RuntimeError(f"{_TDATA_DEPENDENCY_MESSAGE}: {exc}") from exc

    return TDesktop


def _map_password_error(exc: BaseException, password: Optional[str]) -> None:
    """Translate opentele passcode exceptions into stable API error codes."""
    err_msg = str(exc).lower()
    err_type = type(exc).__name__.lower()

    password_hint = (
        "passcode" in err_msg
        or "password" in err_msg
        or "decrypt" in err_msg
        or "passcode" in err_type
        or "password" in err_type
        or "decrypt" in err_type
    )
    if not password_hint:
        return

    if not password:
        raise ValueError("TDATA_PASSWORD_REQUIRED") from None
    if "wrong" in err_msg or "wrong" in err_type or "invalid" in err_msg:
        raise ValueError("TDATA_PASSWORD_INVALID") from None
    if "passcode" in err_msg or "password" in err_msg or "decrypt" in err_msg:
        raise ValueError("TDATA_PASSWORD_INVALID") from None


def _write_pyrogram_session(
    target_session_file: Path,
    *,
    dc_id: int,
    auth_key: bytes,
    user_id: int,
) -> None:
    """Create a Pyrogram-compatible SQLite session from raw tdata credentials."""
    if not isinstance(auth_key, (bytes, bytearray)) or len(auth_key) != 256:
        raise RuntimeError(
            "TDATA_CONVERSION_FAILED: tdata auth key is invalid "
            f"(expected 256 bytes, got {len(auth_key) if auth_key else 0})"
        )

    try:
        target_session_file.unlink()
    except FileNotFoundError:
        pass

    conn = sqlite3.connect(str(target_session_file))
    try:
        conn.executescript(SCHEMA)
        conn.execute("INSERT INTO version VALUES (?)", (SQLiteStorage.VERSION,))
        insert_session_record(
            conn.cursor(),
            dc_id=int(dc_id),
            auth_key=bytes(auth_key),
            date=int(time.time()),
            user_id=int(user_id or 0),
        )
        conn.commit()
    finally:
        conn.close()


def convert_tdata_to_session(
    account_name: str,
    tdata_dir: Path,
    session_dir: Path,
    password: Optional[str] = None,
) -> Path:
    """Convert a Telegram Desktop tdata directory to a Pyrogram SQLite session.

    Uses ``opentele-ng`` only to read/decrypt tdata, then writes the MTProto
    credentials directly. This avoids Telethon/Pyrogram client construction
    and works fully offline.
    """
    tdesktop_cls = _load_tdesktop_class()

    tdata_dir = Path(tdata_dir).resolve()
    session_dir = Path(session_dir).resolve()
    session_dir.mkdir(parents=True, exist_ok=True)
    target_session_file = session_dir / f"{account_name}.session"

    try:
        td = tdesktop_cls(basePath=str(tdata_dir), passcode=password)
    except Exception as exc:
        _map_password_error(exc, password)
        raise RuntimeError(f"TDATA_CONVERSION_FAILED: {exc}") from exc

    if hasattr(td, "isLoaded") and callable(td.isLoaded) and not td.isLoaded():
        raise RuntimeError(
            "TDATA_CONVERSION_FAILED: Failed to load tdata "
            "(invalid structure or passcode)"
        )

    account = getattr(td, "mainAccount", None)
    if account is None:
        accounts = getattr(td, "accounts", None) or []
        if accounts:
            account = accounts[0]
    if account is None:
        raise RuntimeError("TDATA_CONVERSION_FAILED: No account found in tdata")

    auth_key_obj = getattr(account, "authKey", None)
    if auth_key_obj is None:
        raise RuntimeError(
            "TDATA_CONVERSION_FAILED: tdata does not contain a readable auth key"
        )

    auth_key = getattr(auth_key_obj, "key", None)
    dc_id = getattr(auth_key_obj, "dcId", None)
    user_id = getattr(account, "UserId", getattr(account, "user_id", 0))

    if dc_id is None or int(dc_id) <= 0:
        raise RuntimeError("TDATA_CONVERSION_FAILED: tdata auth key has no valid DC id")

    _write_pyrogram_session(
        target_session_file,
        dc_id=int(dc_id),
        auth_key=auth_key,
        user_id=int(user_id or 0),
    )
    return target_session_file


async def import_tdata_session(
    account_name: str,
    zip_payload: bytes | Path,
    *,
    password: Optional[str] = None,
    force: bool = False,
    proxy: Optional[str] = None,
    target_dir: Optional[Path] = None,
    api_id: Optional[int | str] = None,
    api_hash: Optional[str] = None,
) -> Dict[str, Any]:
    """Safely unpack TData zip, convert to session, and delegate to Task 9 import_session.

    Guarantees full temporary directory cleanup on both success and failure.
    """
    temp_dir_str = tempfile.mkdtemp(prefix="tdata_import_")
    temp_dir = Path(temp_dir_str)
    try:
        if isinstance(zip_payload, bytes):
            zip_file = temp_dir / "upload.zip"
            zip_file.write_bytes(zip_payload)
        else:
            zip_file = Path(zip_payload)

        extract_dir = temp_dir / "extracted"
        tdata_dir = extract_tdata_zip(zip_file, extract_dir)

        if not is_valid_tdata_path(tdata_dir):
            raise ValueError(
                "TDATA_INVALID_STRUCTURE: Extracted archive does not contain a valid tdata structure (missing key_datas)"
            )

        converted_dir = temp_dir / "converted"
        converted_dir.mkdir(parents=True, exist_ok=True)
        session_file = convert_tdata_to_session(
            account_name=account_name,
            tdata_dir=tdata_dir,
            session_dir=converted_dir,
            password=password,
        )

        from backend.services.telegram.session_importer import import_session

        return await import_session(
            account_name=account_name,
            payload=session_file.read_bytes(),
            session_type="file",
            force=force,
            proxy=proxy,
            target_dir=target_dir,
            api_id=api_id,
            api_hash=api_hash,
        )
    finally:
        with contextlib.suppress(Exception):
            shutil.rmtree(temp_dir, ignore_errors=True)
