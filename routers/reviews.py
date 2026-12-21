"""One personal spaced repetition schedule across all devices."""
import json
import re
from difflib import SequenceMatcher
from time import time

from fastapi import APIRouter, HTTPException, Response
from pydantic import BaseModel, Field
from sqlalchemy import BigInteger, Column, Integer, Table, Text, and_, case, func, inspect, select

from services import postgres_store as db

router = APIRouter()
DAYS = (1, 3, 7, 14, 30, 60, 120, 180)
LEARNED = 5
PERSONAL = 'personal'
examples = Table('fc_examples', db.metadata,
    Column('de', Text, primary_key=True),
    Column('en', Text, primary_key=True),
    Column('line_de', Text, nullable=False),
    Column('line_en', Text, nullable=False))
reviews = Table('fc_reviews', db.metadata,
    Column('learner', Text, primary_key=True),
    Column('de', Text, primary_key=True),
    Column('en', Text, primary_key=True),
    Column('stage', Integer, nullable=False),
    Column('due', BigInteger, nullable=False))

# Matching words of a German line and its translation, shown in the same color.
line_pairs = Table('fc_line_pairs', db.metadata,
    Column('line_de', Text, primary_key=True),
    Column('line_en', Text, primary_key=True),
    Column('pairs', Text, nullable=False))


class Rating(BaseModel):
    id: int
    due: int
    elapsed_ms: int | None = Field(default=None, ge=0, strict=True)
    missed: bool


def schedule(stage, elapsed_ms, missed):
    """Return the next stage and delay in seconds from active recall time."""
    if missed:
        return 0, 600
    if elapsed_ms is None:
        raise HTTPException(422, 'Correct answers require a flip time.')
    if elapsed_ms > 30000:
        # Correct but slow: repeat the current step sooner, never lose progress.
        return stage, DAYS[stage - 1] * 86400 // 4 if stage else 3600
    stage = min(stage + 1, len(DAYS))
    divisor = 1 if elapsed_ms <= 6000 else 2 if elapsed_ms <= 10000 else 4
    return stage, DAYS[stage - 1] * 86400 // divisor


# Review words and short phrases. Exclude full sentences and grammar exercises
# such as "auf/A" or "warten ___ den Bus".
MAX_WORDS = 5
EXERCISE = re.compile(r'_|/\s*(?:A|D|G|N|Akk|Dat|Gen|Nom)\.?\s*$')
SENTENCE_START = {'ich', 'du', 'er', 'es', 'sie', 'wir', 'ihr', 'man'}


def reviewable(text):
    words = re.findall(r"[^\W\d_]+(?:['’\u00ad-][^\W\d_]+)*", text)
    if not words or len(words) > MAX_WORDS or EXERCISE.search(text):
        return False
    if len(words) < 3:
        return True
    return text.rstrip()[-1] not in '.?!' and words[0].lower() not in SENTENCE_START


def review_cards():
    # Some imported decks put English first in the German column. Recognize
    # their content instead of relying on editable deck names or changing CSVs.
    c = db.cards.c
    reversed_decks = (select(c.deck_id)
                      .where(c.de.like('the %'), c.en.like('der %') |
                             c.en.like('die %') | c.en.like('das %'))
                      .group_by(c.deck_id).having(func.count() >= 5)
                      .correlate(None))
    swap = c.deck_id.in_(reversed_decks)
    return select(c.id, c.deck_id, c.position, case((swap, c.en), else_=c.de).label('de'),
                  case((swap, c.de), else_=c.en).label('en')).subquery()


def shared_progress():
    # Old browser records seed each word until its first shared review.
    # The shared row must win even if a miss resets its stage to zero.
    r = reviews.c
    rank = func.row_number().over(
        partition_by=(r.de, r.en),
        order_by=((r.learner == PERSONAL).desc(), r.stage.desc(), r.due.desc(), r.learner),
    )
    ranked = select(reviews, rank.label('priority')).subquery()
    return select(ranked).where(ranked.c.priority == 1).subquery()


def deck_pairs(conn, deck_id):
    c = review_cards().c
    return [(row.de, row.en) for row in conn.execute(
        select(c.de, c.en).where(c.deck_id == deck_id).order_by(c.position))]


def similar(a, b):
    return SequenceMatcher(None, a.casefold(), b.casefold()).ratio()


def edited_pairs(before, after):
    """Match corrected cards to their old text, ignoring replaced words."""
    kept = set(before) & set(after)
    old = {pair: i for i, pair in enumerate(before) if pair not in kept}
    new = {pair: i for i, pair in enumerate(after) if pair not in kept}
    same_place = len(before) == len(after)
    by_de, by_en, by_place = {}, {}, {}
    for pair, i in old.items():
        by_de.setdefault(pair[0], []).append(pair)
        by_en.setdefault(pair[1], []).append(pair)
        by_place[i] = [pair]
    # Prefer an unchanged German word, then an unchanged translation, then a
    # card in the same row where both sides received small corrections.
    steps = [
        lambda pair, i: [(similar(o[1], pair[1]), o) for o in by_de.get(pair[0], [])],
        lambda pair, i: [(score, o) for o in by_en.get(pair[1], [])
                         if (score := similar(o[0], pair[0])) >= .6],
        lambda pair, i: [(score, o) for o in (by_place.get(i, []) if same_place else [])
                         if (score := min(similar(o[0], pair[0]), similar(o[1], pair[1]))) >= .6],
    ]
    result, used = [], set()
    for candidates in steps:
        for pair, i in list(new.items()):
            options = [item for item in candidates(pair, i) if item[1] not in used]
            if options:
                match = max(options)[1]
                used.add(match)
                del new[pair]
                result.append((match, pair))
    return result


def carry_progress(conn, before, after):
    """Copy review progress to corrected cards. Old records are kept."""
    p, r = shared_progress().c, reviews.c
    for (old_de, old_en), (de, en) in edited_pairs(before, after):
        previous = conn.execute(select(p.stage, p.due).where(p.de == old_de, p.en == old_en)).first()
        if previous and not conn.execute(select(r.de).where(r.de == de, r.en == en)).first():
            conn.execute(reviews.insert().values(learner=PERSONAL, de=de, en=en,
                                                 stage=previous.stage, due=previous.due))


@router.get('/review')
def vocabulary(response: Response):
    response.headers['Cache-Control'] = 'private, no-store'
    source = review_cards()
    progress = shared_progress()
    c, r = source.c, progress.c
    match = and_(r.de == c.de, r.en == c.en)
    x = examples.c
    query = (select(func.min(c.id).label('id'), c.de, c.en, x.line_de, x.line_en,
                    func.coalesce(r.stage, 0).label('stage'), func.coalesce(r.due, 0).label('due'))
             .select_from(source.outerjoin(progress, match).outerjoin(
                 examples, and_(x.de == c.de, x.en == c.en)))
             .group_by(c.de, c.en, r.stage, r.due, x.line_de, x.line_en).order_by(func.min(c.id)))
    with db.transaction() as conn:
        rows = [dict(row) for row in conn.execute(query).mappings()]
    words = [row for row in rows if reviewable(row['de'])]
    return dict(words=words, skipped=len(rows) - len(words), now=int(time()), learned=LEARNED, days=DAYS)


def create_lines(ids):
    """Return a line for each card, generating and saving the missing ones together."""
    from services.ai import generate_lines
    c, x = review_cards().c, examples.c

    def saved(conn, pairs):
        rows = conn.execute(select(examples).where(x.de.in_([de for de, _ in pairs]))).mappings()
        return {(row['de'], row['en']): dict(row) for row in rows if (row['de'], row['en']) in pairs}

    with db.transaction() as conn:
        cards = {row.id: (row.de, row.en) for row in conn.execute(
            select(c.id, c.de, c.en).where(c.id.in_(ids))) if reviewable(row.de)}
        pairs = set(cards.values())
        lines = saved(conn, pairs)
    missing = [dict(de=de, en=en) for de, en in dict.fromkeys(cards.values()) if (de, en) not in lines]
    created = {}
    for item in generate_lines(missing) if missing else []:
        if not isinstance(item, dict) or not all(
                isinstance(item.get(k), str) and item[k].strip() for k in ('de', 'en', 'line_de', 'line_en')):
            continue
        pair = item['de'], item['en']
        if pair in pairs and pair not in lines:
            created[pair] = dict(de=pair[0], en=pair[1],
                                 line_de=item['line_de'].strip(), line_en=item['line_en'].strip())
    if created:
        with db.transaction(write=True) as conn:
            # Another device may have saved a line while this one was generated.
            lines.update(saved(conn, pairs))
            rows = [row for pair, row in created.items() if pair not in lines]
            if rows:
                conn.execute(examples.insert(), rows)
            lines.update({(row['de'], row['en']): row for row in rows})
    return {card_id: lines[pair] for card_id, pair in cards.items() if pair in lines}


class Upcoming(BaseModel):
    ids: list[int] = Field(min_length=1, max_length=20)


@router.post('/review/examples')
def prepare_examples(payload: Upcoming):
    return dict(lines=[dict(id=card_id, line_de=line['line_de'], line_en=line['line_en'])
                       for card_id, line in create_lines(payload.ids).items()])


def valid_pairs(found, line):
    """Keep only matches whose words really stand in the line."""
    def parts(value, text):
        value = [value] if isinstance(value, str) else value
        if not isinstance(value, list) or not value:
            return None
        value = [part.strip() for part in value if isinstance(part, str) and part.strip()]
        inside = all(re.search(r'(?<!\w)' + re.escape(part) + r'(?!\w)', text, re.IGNORECASE) for part in value)
        return value if value and inside else None

    pairs = []
    for item in found if isinstance(found, list) else []:
        if isinstance(item, dict):
            de, en = parts(item.get('de'), line['line_de']), parts(item.get('en'), line['line_en'])
            if de and en:
                pairs.append(dict(de=de, en=en))
    return pairs


@router.post('/review/colors')
def prepare_colors(payload: Upcoming):
    from services.ai import match_translations
    c, x, p = review_cards().c, examples.c, line_pairs.c

    def saved(conn, lines):
        if not inspect(conn).has_table(line_pairs.name):
            return {}
        rows = conn.execute(select(line_pairs).where(p.line_de.in_([de for de, _ in lines])))
        return {(row.line_de, row.line_en): json.loads(row.pairs) for row in rows}

    with db.transaction() as conn:
        cards = {row.id: (row.line_de, row.line_en) for row in conn.execute(
            select(c.id, x.line_de, x.line_en).select_from(c.id.table.join(
                examples, and_(x.de == c.de, x.en == c.en))).where(c.id.in_(payload.ids)))}
        done = saved(conn, set(cards.values()))
    missing = [line for line in dict.fromkeys(cards.values()) if line not in done]
    if missing:
        lines = [dict(line_de=de, line_en=en) for de, en in missing]
        found = match_translations(lines)
        created = {line: valid_pairs(found[str(i)], lines[i]) for i, line in enumerate(missing) if str(i) in found}
        if created:
            with db.transaction(write=True) as conn:
                line_pairs.create(conn, checkfirst=True)
                done.update(saved(conn, set(cards.values())))
                rows = [dict(line_de=line[0], line_en=line[1], pairs=json.dumps(pairs, ensure_ascii=False))
                        for line, pairs in created.items() if line not in done]
                if rows:
                    conn.execute(line_pairs.insert(), rows)
            done = {**created, **done}
    return dict(colors=[dict(id=card_id, pairs=done[line]) for card_id, line in cards.items() if line in done])


@router.post('/review/{card_id}/example')
def create_example(card_id: int):
    line = create_lines([card_id]).get(card_id)
    if not line:
        raise HTTPException(503, 'Line unavailable. Try again later.')
    return line


def record(conn, pair, previous, elapsed_ms, missed, now):
    """Schedule the next review of a word from one answer."""
    stage, delay = schedule(previous.stage if previous else 0, elapsed_ms, missed)
    due = now + delay
    if previous and previous.learner == PERSONAL:
        r = reviews.c
        key = and_(r.learner == PERSONAL, r.de == pair.de, r.en == pair.en)
        conn.execute(reviews.update().where(key).values(stage=stage, due=due))
    else:
        conn.execute(reviews.insert().values(learner=PERSONAL, de=pair.de, en=pair.en, stage=stage, due=due))
    return stage, due


@router.post('/review')
def rate(payload: Rating):
    with db.transaction(write=True) as conn:
        c = review_cards().c
        card = conn.execute(select(c.de, c.en).where(c.id == payload.id)).first()
        if not card or not reviewable(card.de):
            raise HTTPException(409, 'This card changed. Reload your words.')
        progress = shared_progress()
        previous = conn.execute(select(progress).where(
            progress.c.de == card.de, progress.c.en == card.en)).first()
        now = int(time())
        if payload.due != (previous.due if previous else 0) or payload.due > now:
            raise HTTPException(409, 'This word is already scheduled. Reload your words.')
        stage, due = record(conn, card, previous, payload.elapsed_ms, payload.missed, now)
    return dict(stage=stage, due=due, now=now)
