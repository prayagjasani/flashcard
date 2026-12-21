"""Per-browser spaced repetition over distinct German/English pairs."""
import re
from time import time
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Response
from pydantic import BaseModel, Field
from sqlalchemy import BigInteger, Column, Integer, Table, Text, and_, case, func, select

from services import postgres_store as db

router = APIRouter()
DAYS = (1, 3, 7, 14, 30, 60, 120, 180)
LEARNED = 5
reviews = Table('fc_reviews', db.metadata,
    Column('learner', Text, primary_key=True),
    Column('de', Text, primary_key=True),
    Column('en', Text, primary_key=True),
    Column('stage', Integer, nullable=False),
    Column('due', BigInteger, nullable=False))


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
        return min(stage, LEARNED - 1), 3600
    stage = min(stage + 1, len(DAYS))
    divisor = 1 if elapsed_ms <= 3000 else 2 if elapsed_ms <= 10000 else 4
    return stage, DAYS[stage - 1] * 86400 // divisor


# A headword may include a noun article or reflexive marker. Exclude commands,
# example sentences and grammar exercises such as "auf/A".
HEADWORD = re.compile(
    r'(?:(?:der|die|das|der/die|sich|\(sich\))\s+)?'
    r'[A-Za-zÄÖÜäöüßẞ]+(?:[-\u00ad][A-Za-zÄÖÜäöüßẞ]+)*', re.IGNORECASE)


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
    return select(c.id, case((swap, c.en), else_=c.de).label('de'),
                  case((swap, c.de), else_=c.en).label('en')).subquery()


@router.get('/review')
def vocabulary(response: Response, x_learner: UUID = Header()):
    response.headers['Cache-Control'] = 'private, no-store'
    source = review_cards()
    c, r = source.c, reviews.c
    match = and_(r.learner == str(x_learner), r.de == c.de, r.en == c.en)
    query = (select(func.min(c.id).label('id'), c.de, c.en,
                    func.coalesce(r.stage, 0).label('stage'), func.coalesce(r.due, 0).label('due'))
             .select_from(source.outerjoin(reviews, match))
             .group_by(c.de, c.en, r.stage, r.due).order_by(func.min(c.id)))
    with db.transaction() as conn:
        words = [dict(row) for row in conn.execute(query).mappings() if HEADWORD.fullmatch(row.de)]
    return dict(words=words, now=int(time()), learned=LEARNED, days=DAYS)


@router.post('/review')
def rate(payload: Rating, x_learner: UUID = Header()):
    with db.transaction(write=True) as conn:
        c = review_cards().c
        card = conn.execute(select(c.de, c.en).where(c.id == payload.id)).first()
        if not card or not HEADWORD.fullmatch(card.de):
            raise HTTPException(409, 'This card changed. Reload your words.')
        r = reviews.c
        key = and_(r.learner == str(x_learner), r.de == card.de, r.en == card.en)
        previous = conn.execute(select(reviews).where(key)).first()
        now = int(time())
        if payload.due != (previous.due if previous else 0) or payload.due > now:
            raise HTTPException(409, 'This word is already scheduled. Reload your words.')
        stage, delay = schedule(previous.stage if previous else 0, payload.elapsed_ms, payload.missed)
        due = now + delay
        if previous:
            conn.execute(reviews.update().where(key).values(stage=stage, due=due))
        else:
            conn.execute(reviews.insert().values(learner=str(x_learner), de=card.de,
                                                 en=card.en, stage=stage, due=due))
    return dict(stage=stage, due=due, now=now)
