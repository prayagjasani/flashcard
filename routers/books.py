"""Books that are read page by page after learning each page's vocabulary."""
import json
import re
import threading
from contextlib import closing
from io import BytesIO
from time import time
from uuid import uuid4

from fastapi import APIRouter, File, Form, HTTPException, Response, UploadFile
from pydantic import BaseModel, Field
from sqlalchemy import Column, ForeignKey, Integer, Table, Text, UniqueConstraint, and_, func, inspect, select

from routers.pdfs import _PDF_RENDER_LOCK, pdfium
from routers.reviews import examples, record, review_cards, reviewable, shared_progress
from services import book_text, postgres_store as db
from services.executor import get_executor
from services.storage import R2_BUCKET_NAME, r2_client

router = APIRouter(prefix='/api')
MAX_BYTES = 50 * 1024 * 1024
MIN_TEXT = 40  # Fewer letters than this in the PDF means a scanned page.

books = Table('fc_books', db.metadata,
    Column('id', Integer, primary_key=True), Column('name', Text, nullable=False),
    Column('file', Text, nullable=False), Column('pages', Integer, nullable=False),
    Column('page', Integer, nullable=False, default=1))
pages = Table('fc_book_pages', db.metadata,
    Column('id', Integer, primary_key=True),
    Column('book_id', Integer, ForeignKey('fc_books.id'), nullable=False, index=True),
    Column('number', Integer, nullable=False), Column('sentences', Text, nullable=False),
    Column('opened', Integer, nullable=False, default=0), UniqueConstraint('book_id', 'number'))
words = Table('fc_book_words', db.metadata,
    Column('id', Integer, primary_key=True),
    Column('page_id', Integer, ForeignKey('fc_book_pages.id'), nullable=False, index=True),
    Column('position', Integer, nullable=False), Column('de', Text, nullable=False),
    Column('en', Text, nullable=False), Column('form', Text, nullable=False),
    Column('sentence', Integer, nullable=False), Column('done', Integer, nullable=False, default=0))
TABLES = [books, pages, words]

# Pages being prepared by this server. A restart simply prepares them again.
_working, _failed, _lock = set(), {}, threading.Lock()
_last_pdf = (None, b'')


class Answer(BaseModel):
    missed: bool
    elapsed_ms: int = Field(ge=0, strict=True)


class Position(BaseModel):
    page: int = Field(ge=1)


def storage():
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(400, 'Cloudflare R2 is not configured')
    if pdfium is None:
        raise HTTPException(500, 'PDF support is not installed')
    return r2_client


def find_book(conn, book_id):
    book = None
    if inspect(conn).has_table('fc_books'):
        book = conn.execute(select(books).where(books.c.id == book_id)).first()
    if not book:
        raise HTTPException(404, 'Book not found')
    return book


def find_page(conn, book_id, number):
    return conn.execute(select(pages).where(pages.c.book_id == book_id, pages.c.number == number)).first()


def check_number(book, number):
    if not 1 <= number <= book.pages:
        raise HTTPException(404, f'This book has {book.pages} pages')


def image_key(book, number):
    return f'{book.file.removesuffix(".pdf")}/{number}.jpg'


@router.get('/books')
def list_books():
    with db.transaction() as conn:
        # The tables are created with the first book.
        if not inspect(conn).has_table('fc_books'):
            return []
        b = books.c
        return [dict(row) for row in conn.execute(
            select(b.id, b.name, b.pages, b.page).order_by(b.id.desc())).mappings()]


@router.post('/books')
def add_book(name: str = Form(...), file: UploadFile = File(...)):
    client = storage()
    name = ' '.join(name.split())[:120]
    if not name:
        raise HTTPException(400, 'Give the book a name')
    content = file.file.read(MAX_BYTES + 1)
    if len(content) > MAX_BYTES:
        raise HTTPException(413, 'The PDF is larger than 50 MB')
    try:
        with _PDF_RENDER_LOCK, pdfium.PdfDocument(BytesIO(content)) as doc:
            count = len(doc)
    except Exception:
        raise HTTPException(400, 'This file could not be opened. Choose a PDF without a password.') from None
    if not count:
        raise HTTPException(400, 'This PDF has no pages')
    key = f'{R2_BUCKET_NAME}/books/{uuid4().hex}.pdf'
    try:
        client.put_object(Bucket=R2_BUCKET_NAME, Key=key, Body=content, ContentType='application/pdf')
    except Exception:
        raise HTTPException(502, 'The book could not be saved. Try again.') from None
    with db.transaction(write=True) as conn:
        db.metadata.create_all(conn, tables=TABLES)
        book_id = conn.execute(books.insert().values(name=name, file=key, pages=count, page=1)
                               .returning(books.c.id)).scalar_one()
    return dict(id=book_id, name=name, pages=count, page=1)


@router.delete('/books/{book_id}')
def delete_book(book_id: int):
    """Remove the book. Words already studied stay in the library."""
    client = storage()
    with db.transaction(write=True) as conn:
        book = find_book(conn, book_id)
        conn.execute(words.delete().where(words.c.page_id.in_(select(pages.c.id).where(pages.c.book_id == book_id))))
        conn.execute(pages.delete().where(pages.c.book_id == book_id))
        conn.execute(books.delete().where(books.c.id == book_id))
    try:
        prefix = book.file.removesuffix('.pdf')
        for part in client.get_paginator('list_objects_v2').paginate(Bucket=R2_BUCKET_NAME, Prefix=prefix):
            for item in part.get('Contents', []):
                client.delete_object(Bucket=R2_BUCKET_NAME, Key=item['Key'])
    except Exception:
        pass  # The book is gone from the app; only unused files remain.
    return dict(ok=True)


@router.post('/books/{book_id}/position')
def save_position(book_id: int, payload: Position):
    with db.transaction(write=True) as conn:
        check_number(find_book(conn, book_id), payload.page)
        conn.execute(books.update().where(books.c.id == book_id).values(page=payload.page))
    return dict(ok=True)


def load_pdf(key):
    global _last_pdf
    if _last_pdf[0] != key:
        _last_pdf = key, storage().get_object(Bucket=R2_BUCKET_NAME, Key=key)['Body'].read()
    return _last_pdf[1]


def read_page(content, number):
    """Return the text stored in the PDF and a picture of the page."""
    with _PDF_RENDER_LOCK, pdfium.PdfDocument(BytesIO(content)) as doc:
        with closing(doc[number - 1]) as page:
            with closing(page.get_textpage()) as text_page:
                text = text_page.get_text_range()
            scale = min(4.0, 1800 / max(*page.get_size(), 1))
            with closing(page.render(scale=scale)) as bitmap, bitmap.to_pil() as image, BytesIO() as out:
                image.convert('RGB').save(out, format='JPEG', quality=82)
                return text, out.getvalue()


def prepare(book_id, number):
    from services.ai import find_page_words, read_page_image
    with db.transaction() as conn:
        book = find_book(conn, book_id)
        if find_page(conn, book_id, number):
            return
    text, image = read_page(load_pdf(book.file), number)
    storage().put_object(Bucket=R2_BUCKET_NAME, Key=image_key(book, number), Body=image, ContentType='image/jpeg')
    if book_text.letters(text) < MIN_TEXT:
        text = read_page_image(image)
        if text is None:
            raise RuntimeError('The scanned page could not be read')
    sentences = book_text.page_sentences(text)
    found = []
    if sentences:
        result = find_page_words([sentence['de'] for sentence in sentences])
        if result is None:
            raise RuntimeError('The words could not be prepared')
        for i, sentence in enumerate(sentences):
            translation = result['translations'].get(str(i))
            sentence['en'] = translation.strip() if isinstance(translation, str) else ''
        found = [word for word in book_text.vocabulary(result['words'], sentences) if reviewable(word['de'])]
    with db.transaction(write=True) as conn:
        find_book(conn, book_id)
        if find_page(conn, book_id, number):
            return
        # Words the learner already has keep their existing card and progress.
        known = {}
        for source in (review_cards().c, shared_progress().c):
            for row in conn.execute(select(source.de, source.en)):
                known[book_text.headword(row.de)] = (row.de, row.en)
        page_id = conn.execute(pages.insert().values(
            book_id=book_id, number=number, sentences=json.dumps(sentences, ensure_ascii=False), opened=0)
            .returning(pages.c.id)).scalar_one()
        rows = []
        for i, word in enumerate(found):
            de, en = known.get(book_text.headword(word['de']), (word['de'], word['en']))
            rows.append(dict(page_id=page_id, position=i, de=de, en=en, form=word['form'],
                             sentence=word['sentence'], done=0))
        if rows:
            conn.execute(words.insert(), rows)


def run(key):
    try:
        prepare(*key)
    except HTTPException as error:
        _failed[key] = str(error.detail)
    except RuntimeError as error:
        _failed[key] = str(error)
    except Exception:
        _failed[key] = 'This page could not be prepared'
    finally:
        with _lock:
            _working.discard(key)


@router.post('/books/{book_id}/pages/{number}/prepare')
def start_page(book_id: int, number: int):
    storage()
    with db.transaction() as conn:
        check_number(find_book(conn, book_id), number)
        if find_page(conn, book_id, number):
            return dict(status='ready')
    key = book_id, number
    with _lock:
        if key in _working:
            return dict(status='working')
        _working.add(key)
        _failed.pop(key, None)
    get_executor().submit(run, key)
    return dict(status='working')


def page_words(conn, page_id):
    """Page words with their progress. A word learned anywhere counts as done."""
    p, w, other = shared_progress().c, words.c, words.alias().c
    answered = select(func.max(other.done)).where(other.de == w.de, other.en == w.en).scalar_subquery()
    rows = conn.execute(select(w.id, w.de, w.en, w.form, w.sentence, answered.label('answered'),
                               func.coalesce(p.stage, 0).label('stage'))
                        .select_from(words.outerjoin(p.de.table, and_(p.de == w.de, p.en == w.en)))
                        .where(w.page_id == page_id).order_by(w.position)).mappings()
    return [dict(id=row['id'], de=row['de'], en=row['en'], form=row['form'], sentence=row['sentence'],
                 done=bool(row['answered'] or row['stage'] > 0)) for row in rows]


@router.get('/books/{book_id}/pages/{number}')
def get_page(book_id: int, number: int, response: Response):
    response.headers['Cache-Control'] = 'private, no-store'
    key = book_id, number
    with db.transaction() as conn:
        book = find_book(conn, book_id)
        check_number(book, number)
        info = dict(book=dict(id=book.id, name=book.name, pages=book.pages), number=number)
        page = find_page(*(conn, *key))
        if not page:
            if key in _working:
                return dict(info, status='working')
            return dict(info, status='failed', error=_failed[key]) if key in _failed else dict(info, status='missing')
        listed = page_words(conn, page.id)
    # Once open, a page stays open even if one of its words is missed later.
    opened = bool(page.opened) or all(word['done'] for word in listed)
    if opened and not page.opened:
        with db.transaction(write=True) as conn:
            conn.execute(pages.update().where(pages.c.id == page.id).values(opened=1))
    return dict(info, status='ready', opened=opened, sentences=json.loads(page.sentences), words=listed)


@router.get('/books/{book_id}/pages/{number}/image')
def page_image(book_id: int, number: int):
    with db.transaction() as conn:
        book = find_book(conn, book_id)
        check_number(book, number)
    try:
        body = storage().get_object(Bucket=R2_BUCKET_NAME, Key=image_key(book, number))['Body'].read()
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(404, 'The page picture is not ready') from None
    return Response(body, media_type='image/jpeg', headers={'Cache-Control': 'private, max-age=86400'})


def add_card(conn, book, word, sentence):
    """Put a studied word in the book's deck so it joins the daily review."""
    c, x = db.cards.c, examples.c
    source = review_cards().c
    if not conn.execute(select(source.id).where(source.de == word.de, source.en == word.en)).first():
        name = db.normalized('Book_' + re.sub(r'[^\w-]+', '_', book.name)[:40])
        deck_id = conn.scalar(select(db.decks.c.id).where(db.decks.c.name == name))
        if deck_id is None:
            position = (conn.scalar(select(func.max(db.decks.c.position))) or 0) + 1
            deck_id = conn.execute(db.decks.insert().values(name=name, position=position)
                                   .returning(db.decks.c.id)).scalar_one()
        last = conn.scalar(select(func.max(c.position)).where(c.deck_id == deck_id))
        conn.execute(db.cards.insert().values(deck_id=deck_id, position=0 if last is None else last + 1,
                                              en=word.en, de=word.de))
    if not conn.execute(select(x.de).where(x.de == word.de, x.en == word.en)).first():
        conn.execute(examples.insert().values(de=word.de, en=word.en, line_de=sentence['de'],
                                              line_en=sentence.get('en', '')))


@router.post('/book-words/{word_id}')
def answer(word_id: int, payload: Answer):
    with db.transaction(write=True) as conn:
        w = words.c
        word = None
        if inspect(conn).has_table('fc_book_words'):
            word = conn.execute(select(words).where(w.id == word_id)).first()
        if not word:
            raise HTTPException(404, 'Word not found')
        page = conn.execute(select(pages).where(pages.c.id == word.page_id)).one()
        book = find_book(conn, page.book_id)
        add_card(conn, book, word, json.loads(page.sentences)[word.sentence])
        p = shared_progress().c
        previous = conn.execute(select(p.learner, p.stage, p.due).where(p.de == word.de, p.en == word.en)).first()
        now = int(time())
        # Repeating a missed word straight away finishes the page but not its schedule.
        if not previous or previous.due <= now:
            record(conn, word, previous, payload.elapsed_ms, payload.missed, now)
        if not payload.missed:
            conn.execute(words.update().where(w.id == word_id).values(done=1))
    return dict(done=not payload.missed)
