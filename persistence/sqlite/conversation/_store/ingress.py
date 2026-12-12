"""Bounded ingress reads and idempotent writes under the transcript writer lock."""
import logging
import time

from persistence.conversation.messages import IngressContext, UnsettledObservation
from .messages import _bump_session_counters, _check_transcript_write_guards, _message_row_params
from .messages_sql import _INSERT_MESSAGE_SQL
from .rules import stamp_message_uid

logger = logging.getLogger(__name__)


def _existing(conn, sid, message_id):
    row = conn.execute('SELECT observed FROM messages WHERE session_id=? AND platform_message_id=? LIMIT 1',
                       (sid, message_id)).fetchone()
    return bool(row[0]) if row else None


def read_context(db, sid, required_message_id, message_id):
    with db._read_ctx() as conn:
        session = conn.execute('SELECT end_reason FROM sessions WHERE id=?', (sid,)).fetchone()
        if session is None or session[0] is not None:
            return None
        if required_message_id and not conn.execute(
            'SELECT 1 FROM messages WHERE session_id=? AND platform_message_id=? LIMIT 1',
            (sid, required_message_id)).fetchone():
            return None
        duplicate = _existing(conn, sid, message_id) if message_id else None
        rows = conn.execute(
            "SELECT role, length(content), CASE WHEN length(content)<=6000 THEN content END "
            "FROM messages WHERE session_id=? AND (platform_message_id IS NULL OR platform_message_id != ?) "
            "AND active=1 AND role IN ('user','assistant') AND typeof(content)='text' "
            "AND (display_kind IS NULL OR display_kind NOT IN ('hidden','session_meta')) "
            "ORDER BY id DESC LIMIT 12", (sid, message_id or '')).fetchall()
    history, remaining = [], 6000
    for role, size, content in rows:
        if size > remaining:
            if not history:
                return None  # no complete most-recent entry: insufficient context
            break
        if content:
            history.append((role, content))
            remaining -= size
    return IngressContext(tuple(reversed(history)), duplicate is True)


def _insert(db, conn, sid, message_id, text, *, observed, timestamp=None):
    message = {'role': 'user', 'content': text, 'observed': observed,
               'platform_message_id': message_id,
               'display_metadata': {'ingress_observation': True} if observed else None}
    stamp_message_uid(message)
    params = _message_row_params(db, sid, 'user', message, None, timestamp or time.time(), keep_reasoning=False)
    _check_transcript_write_guards(db, conn, sid, None)
    conn.execute(_INSERT_MESSAGE_SQL, params)
    _bump_session_counters(conn, sid, 1, 0, unit=True)


def observe(db, sid, message_id, text, current):
    def write(conn):
        saved = _existing(conn, sid, message_id)
        if saved is not None:
            return saved
        row = conn.execute('SELECT end_reason FROM sessions WHERE id=?', (sid,)).fetchone()
        if row is None or row[0] is not None:
            return False
        if not current():
            return False
        _insert(db, conn, sid, message_id, text, observed=True)
        return True
    try:
        return db._execute_write(write, patience_s=0.25)
    except Exception:
        logger.debug("Confirming ingress observation after a write error", exc_info=True)
        try:
            # A failed rollback may leave a live writer transaction. A separate reader
            # seeing no row cannot prove that this transaction will never commit later.
            with db._lock:
                if db._conn is None or db._conn.in_transaction:
                    raise UnsettledObservation("ingress writer has not settled")
            with db._read_ctx() as conn:
                return _existing(conn, sid, message_id) is True
        except Exception as exc:
            raise UnsettledObservation('ingress observation settlement unavailable') from exc


def recover_input(db, sid, message_id, text, timestamp):
    """Existing shutdown-spool replay; a committed observation wins over its recovery copy."""
    if not message_id:
        raise ValueError('ingress recovery requires a stable message ID')
    def write(conn):
        if _existing(conn, sid, message_id) is not None:
            return
        _insert(db, conn, sid, message_id, text, observed=False, timestamp=timestamp)
    db._execute_write(write)
