"""Bounded read-only ingress context and idempotent transcript ownership.

Run off the event loop. No ordinary transcript retry queue is involved: returning
False means the caller may dispatch; an uncertain write raises and requires recovery.
"""
from dataclasses import dataclass
from persistence.conversation.messages import UnsettledObservation


@dataclass(frozen=True)
class IngressMessage:
    role: str
    content: str


@dataclass(frozen=True)
class Snapshot:
    session_key: str
    session_id: str
    history: tuple[IngressMessage, ...]
    already_observed: bool = False


def _current(store, key, sid=None):
    # No loading or I/O under shared locks. Unloaded/contended state means allow.
    if not store._lock.acquire(blocking=False):
        return None
    try:
        entry = store._entries.get(key)
        if entry is None or entry.suspended or (sid is not None and entry.session_id != sid):
            return None
        candidate = entry.session_id
    finally:
        store._lock.release()
    lock = store._get_transcript_drain_lock()
    if not lock.acquire(blocking=False):
        return None
    try:
        if store._dirty_transcripts.get(candidate) or store._follow_reroutes(candidate) != candidate:
            return None
    finally:
        lock.release()
    return candidate


def read_snapshot(store, session_key, *, required_message_id=None, message_id=None):
    sid = _current(store, session_key)
    if sid is None:
        return None
    db = store._persistence_for_key(session_key)
    if db is None:
        return None
    context = db.messages.ingress_context(sid, required_message_id, message_id)
    if context is None or _current(store, session_key, sid) is None:
        return None
    history = tuple(IngressMessage(role, content) for role, content in context.history)
    return Snapshot(session_key, sid, history, context.already_observed)


def observe(store, snapshot, message_id, text, *, commit_guard=None):
    """Settle observation once. No write or retry is left behind after False.

    Acquire the SQLite writer before validating the current routing generation. An
    observation admitted there precedes a later reset; resets already published reject
    it. Do not hold store/drain locks during disk I/O or SQLite lock retries.
    """
    if not message_id or _current(store, snapshot.session_key, snapshot.session_id) is None:
        return False
    sid = snapshot.session_id
    db = store._persistence_for_key(snapshot.session_key)
    if db is None:
        return False

    def current():
        if _current(store, snapshot.session_key, sid) is None:
            return False
        if commit_guard is None:
            return True
        try:
            return commit_guard() is True
        except Exception:  # health: allow BLE001 -- a third-party commit guard must confirm before writing
            return False

    return db.messages.observe_input(sid, message_id, text, current)
