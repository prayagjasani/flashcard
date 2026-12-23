"""Normalized card library. Media continues to live in R2.

Schema creation/import is explicit; request handlers never initialize an empty DB.
"""
import csv
import io
import os
from contextlib import contextmanager
from functools import lru_cache
from time import time
from weakref import WeakKeyDictionary

from fastapi import HTTPException
from sqlalchemy import (MetaData, Table, Column, Integer, Text, ForeignKey,
                        UniqueConstraint, CheckConstraint, create_engine, select,
                        func, text, delete, update, event, inspect)
from sqlalchemy.exc import DisconnectionError, SQLAlchemyError, IntegrityError
from sqlalchemy.engine import make_url
from utils import safe_deck_name

metadata = MetaData()
folders = Table('fc_folders', metadata,
    Column('id', Integer, primary_key=True), Column('name', Text, nullable=False, unique=True),
    Column('parent_id', Integer, ForeignKey('fc_folders.id', ondelete='SET NULL'), index=True),
    Column('position', Integer, nullable=False, default=0),
    CheckConstraint('parent_id IS NULL OR parent_id <> id'))
decks = Table('fc_decks', metadata,
    Column('id', Integer, primary_key=True), Column('name', Text, nullable=False, unique=True),
    Column('folder_id', Integer, ForeignKey('fc_folders.id', ondelete='SET NULL'), index=True),
    Column('position', Integer, nullable=False, default=0),
    Column('last_modified', Text, nullable=True))
cards = Table('fc_cards', metadata,
    Column('id', Integer, primary_key=True),
    Column('deck_id', Integer, ForeignKey('fc_decks.id', ondelete='CASCADE'), nullable=False, index=True),
    Column('position', Integer, nullable=False), Column('en', Text, nullable=False),
    Column('de', Text, nullable=False), UniqueConstraint('deck_id', 'position'))
state = Table('fc_state', metadata, Column('key', Text, primary_key=True), Column('value', Text, nullable=False))


@lru_cache(maxsize=1)
def engine():
    raw = next((os.getenv(key) for key in ('NEON_DATABASE_URL', 'NEON_URL', 'DATABASE_URL') if os.getenv(key)), None)
    if not raw:
        raise HTTPException(503, 'PostgreSQL connection is not configured')
    try:
        url = make_url(raw).set(drivername='postgresql+psycopg')
        # Opening a connection takes several round trips, so a few are kept open. Neon's own
        # pooler does not support prepared statements that outlive a transaction.
        created = create_engine(url, pool_size=5, max_overflow=10, hide_parameters=True, connect_args={
            'connect_timeout': 10, 'prepare_threshold': None, 'keepalives_idle': 30})
        check_idle(created)
        return created
    except Exception:
        raise HTTPException(503, 'Invalid PostgreSQL configuration') from None


# Neon stops after five idle minutes and drops its connections. Seconds without use:
TRUST, REPLACE = 10, 240


def check_idle(created):
    """Test a connection that was idle for a while, and replace one that was idle for long."""
    @event.listens_for(created, 'checkin')
    def used(connection, record):
        record.info['used'] = time()

    @event.listens_for(created, 'checkout')
    def check(connection, record, proxy):
        idle = time() - record.info.get('used', time())
        if idle < TRUST:
            return
        try:
            alive = idle < REPLACE and created.dialect.do_ping(connection)
        except Exception:
            alive = False
        if not alive:
            raise DisconnectionError()  # The pool opens a new connection instead.


# What was found once in each database. A missing table or import is looked up again.
_found = WeakKeyDictionary()


def has_table(conn, name):
    known = _found.setdefault(conn.dialect, set())
    if name in known:
        return True
    exists = inspect(conn).has_table(name)
    # A table created in an open transaction could still be rolled back.
    if exists and conn.get_execution_options().get('reading'):
        known.add(name)
    return exists


def normalized(name):
    name = safe_deck_name(name or '')
    if not name:
        raise HTTPException(400, 'Name is required')
    return name


def parse_csv(content):
    try:
        rows = list(csv.reader(io.StringIO(content.lstrip('\ufeff')), strict=True))
    except csv.Error:
        raise HTTPException(400, 'Invalid CSV content') from None
    result = []
    for number, row in enumerate(rows, 1):
        if not row or not any(cell.strip() for cell in row):
            continue
        if len(row) != 2 or not all(cell.strip() for cell in row):
            raise HTTPException(400, f'CSV row {number} must contain English and German text')
        result.append({'en': row[0].strip(), 'de': row[1].strip()})
    return result


@contextmanager
def transaction(write=False):
    try:
        source = engine()
        if not write and source.dialect.name == 'postgresql':
            # Reading needs no BEGIN and COMMIT, which each cost a round trip.
            source = source.execution_options(isolation_level='AUTOCOMMIT')
        with source.begin() as conn:
            conn = conn.execution_options(reading=not write)
            if write and conn.dialect.name == 'postgresql':
                conn.execute(text('SELECT pg_advisory_xact_lock(74318021)'))
            elif write and conn.dialect.name == 'sqlite':
                # Previews and tests: one writer at a time too, from its first read on.
                conn.exec_driver_sql('BEGIN IMMEDIATE')
            known = _found.setdefault(conn.dialect, set())
            if 'ready' not in known:
                if conn.execute(select(state.c.value).where(state.c.key == 'ready')).scalar() != '1':
                    raise HTTPException(503, 'PostgreSQL library has not been imported and verified')
                known.add('ready')
            yield conn
    except IntegrityError:
        raise HTTPException(409, 'Name already exists or a referenced item changed') from None
    except SQLAlchemyError:
        raise HTTPException(503, 'PostgreSQL is unavailable; no fallback write was made') from None


def find(conn, table, name):
    row = conn.execute(select(table).where(table.c.name == normalized(name))).mappings().first()
    if row is None:
        raise HTTPException(404, 'Folder not found' if table is folders else 'Deck not found')
    return row


def get_cards(name):
    with transaction() as conn:
        deck = find(conn, decks, name)
        return [dict(row) for row in conn.execute(select(cards.c.en, cards.c.de).where(cards.c.deck_id == deck['id']).order_by(cards.c.position)).mappings()]


def list_decks():
    with transaction() as conn:
        saved = {row.id: row for row in conn.execute(select(folders.c.id, folders.c.name, folders.c.parent_id))}

        def path(folder_id):
            names = []
            while folder_id in saved and len(names) < len(saved):
                names.insert(0, saved[folder_id].name)
                folder_id = saved[folder_id].parent_id
            return '/'.join(names)

        # The folder a deck was imported from can tell its language level.
        return [{'name': row['name'], 'last_modified': row['last_modified'], 'count': row['count'], 'folder': path(row['folder_id'])} for row in conn.execute(
            select(decks.c.name, decks.c.last_modified, decks.c.folder_id, func.count(cards.c.id).label('count'))
            .select_from(decks.outerjoin(cards, cards.c.deck_id == decks.c.id))
            .group_by(decks.c.id, decks.c.name, decks.c.last_modified, decks.c.folder_id)
            .order_by(decks.c.last_modified.desc().nulls_last(), decks.c.id)
        ).mappings()]


def export_csv(name):
    content = io.StringIO()
    csv.writer(content).writerows((c['en'], c['de']) for c in get_cards(name))
    return {'name': normalized(name), 'file': f'csv/{normalized(name)}.csv', 'csv': content.getvalue()}


def check_free(conn, name):
    if conn.execute(select(decks.c.id).where(decks.c.name == name)).first():
        raise HTTPException(409, 'You already have a deck with this name. Choose another one.')


def deck_change(action, payload):
    from datetime import datetime, timezone
    with transaction(write=True) as conn:
        name = normalized(getattr(payload, 'name', None) or getattr(payload, 'old_name', None))
        if action in ('create', 'update'):
            rows = parse_csv(payload.data if action == 'create' else payload.content)
            if action == 'create' and not rows:
                raise HTTPException(400, 'No valid cards found')
            now = datetime.now(timezone.utc).isoformat()
            if action == 'create':
                check_free(conn, name)
                position = (conn.execute(select(func.max(decks.c.position))).scalar() or 0) + 1
                did = conn.execute(decks.insert().values(name=name, position=position, last_modified=now).returning(decks.c.id)).scalar_one()
            else:
                did = find(conn, decks, name)['id']
                # Never overwrite cards that this editor has not seen.
                if payload.previous is not None:
                    current = [{key: value.strip() for key, value in row.items()} for row in conn.execute(select(cards.c.en, cards.c.de).where(
                        cards.c.deck_id == did).order_by(cards.c.position)).mappings()]
                    if current != parse_csv(payload.previous):
                        raise HTTPException(409, 'This deck was changed somewhere else. Reload it and try again.')
                from routers.reviews import carry_progress, deck_pairs
                before = deck_pairs(conn, did)
                conn.execute(update(decks).where(decks.c.id == did).values(last_modified=now))
                conn.execute(delete(cards).where(cards.c.deck_id == did))
            if rows:
                conn.execute(cards.insert(), [dict(deck_id=did, position=i, **row) for i, row in enumerate(rows)])
            if action == 'update':
                carry_progress(conn, before, deck_pairs(conn, did))
        else:
            item = find(conn, decks, name)
            if action == 'delete':
                conn.execute(delete(decks).where(decks.c.id == item['id']))
            elif action == 'rename':
                if normalized(payload.new_name) != item['name']:
                    check_free(conn, normalized(payload.new_name))
                conn.execute(update(decks).where(decks.c.id == item['id']).values(name=normalized(payload.new_name)))
    # Shared audio is kept: deleting it would affect other decks using the same word.
    if action in ('create', 'update'):
        from services.audio import background_audio_generation
        background_audio_generation({row['de'] for row in rows})
    return {'ok': True, 'name': name, 'new_name': getattr(payload, 'new_name', None), 'rows': len(rows) if action in ('create', 'update') else 0,
            'index_updated': True, 'audio_status': 'available_on_demand'}
