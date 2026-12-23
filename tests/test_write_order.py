"""Several pages may prepare the same lines and colors at once. No AI, storage or real database is contacted."""
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from fastapi import HTTPException
from sqlalchemy import create_engine, func, select
from sqlalchemy.pool import NullPool

from models import DeckCreate
from routers import reviews
from scripts.migrate_csv import migrate
from services import ai, postgres_store as db

PAGES = 6


class WriteOrderTest(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        # Every page gets a connection of its own, as on a real server.
        self.engine = create_engine('sqlite:///' + str(Path(folder) / 'test.db'), poolclass=NullPool,
                                    connect_args={'timeout': 20})
        self.enterContext(patch.object(db, 'engine', return_value=self.engine))
        self.enterContext(patch('services.audio.background_audio_generation'))
        with self.engine.begin() as conn:
            migrate(conn, ([], [], [], 0))
            reviews.line_pairs.drop(conn, checkfirst=True)
        db.deck_change('create', DeckCreate(name='A', data='the tree,der Baum\nthe house,das Haus'))

    def together(self, prepare, ai_function, answer):
        """Every page asks the AI before any of them saves."""
        gate = threading.Barrier(PAGES, timeout=20)

        def generate(items):
            gate.wait()
            return answer(items)

        with patch.object(ai, ai_function, side_effect=generate), ThreadPoolExecutor(PAGES) as pool:
            return list(pool.map(lambda _: prepare(reviews.Upcoming(ids=[1, 2])), range(PAGES)))

    def count(self, table):
        with self.engine.connect() as conn:
            return conn.execute(select(func.count()).select_from(table)).scalar()

    def test_pages_opened_together_save_lines_and_colors_once(self):
        lines = self.together(reviews.prepare_examples, 'generate_lines', lambda items: [
            dict(item, line_de='Hier ist ' + item['de'], line_en='Here is ' + item['en']) for item in items])
        self.assertEqual([len(result['lines']) for result in lines], [2] * PAGES)
        self.assertEqual(self.count(reviews.examples), 2)
        # The table for the colors does not exist yet either.
        colors = self.together(reviews.prepare_colors, 'match_translations', lambda items: {
            str(i): [dict(de='Hier', en='Here')] for i in range(len(items))})
        self.assertEqual([len(result['colors']) for result in colors], [2] * PAGES)
        self.assertEqual(self.count(reviews.line_pairs), 2)

    def test_a_real_conflict_is_still_reported(self):
        with self.assertRaises(HTTPException) as caught:
            db.deck_change('create', DeckCreate(name='A', data='the dog,der Hund'))
        self.assertEqual(caught.exception.status_code, 409)
        self.assertEqual(len(db.get_cards('A')), 2)


if __name__ == '__main__':
    unittest.main()
