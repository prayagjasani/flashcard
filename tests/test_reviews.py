import unittest
from unittest.mock import patch
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from routers import reviews, decks
from services import postgres_store as db
from scripts.migrate_csv import migrate


class ReviewTests(unittest.TestCase):
    def setUp(self):
        engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
        self.addCleanup(engine.dispose)
        self.enterContext(patch.object(db, 'engine', return_value=engine))
        self.enterContext(patch('services.audio.background_audio_generation'))
        with engine.begin() as conn:
            migrate(conn, ([], [], [], 0))
        app = FastAPI()
        app.include_router(reviews.router)
        app.include_router(decks.router)
        self.client = TestClient(app, headers={'X-Learner': str(uuid4())})
        for name in ['One', 'Two']:
            response = self.client.post('/deck/create', json={'name': name, 'data': '"Hi, hello",Hallo'})
            self.assertEqual(response.status_code, 200)

    def test_only_headwords_can_be_reviewed(self):
        data = ('should I wait?,Soll ich warten?\ncome here,Komm her\n'
                'the table,der Tisch\nto hurry,sich beeilen\nwait,auf/A')
        self.client.post('/deck/create', json={'name': 'Mixed', 'data': data})
        words = self.client.get('/review').json()['words']
        self.assertEqual({w['de'] for w in words}, {'Hallo', 'der Tisch', 'sich beeilen'})
        with db.transaction() as conn:
            sentence = conn.scalar(db.select(db.cards.c.id).where(db.cards.c.de == 'Soll ich warten?'))
        self.assertIsNotNone(sentence)
        rating = dict(id=sentence, due=0, missed=False, elapsed_ms=2000)
        self.assertEqual(self.client.post('/review', json=rating).status_code, 409)

    def test_reversed_columns_are_consistent_when_grading(self):
        data = '\n'.join('die ' + word + ',the item' for word in ['Woche','Uhr','Zeit','Tür','Hand'])
        self.client.post('/deck/create', json={'name':'Reversed','data':data})
        words = self.client.get('/review').json()['words']
        word = next(w for w in words if w['de'] == 'die Woche')
        self.assertEqual(word['en'], 'the item')
        self.client.post('/review', json=dict(id=word['id'], due=0, missed=False, elapsed_ms=2000))
        refreshed = self.client.get('/review').json()['words']
        self.assertEqual(next(w['stage'] for w in refreshed if w['id'] == word['id']), 1)

    def test_timing_intervals(self):
        for ms, delay in [(3000,86400),(3001,43200),(10000,43200),(10001,21600),(30000,21600)]:
            self.assertEqual(reviews.schedule(0, ms, False), (1, delay))
        self.assertEqual(reviews.schedule(5, 30001, False), (4, 3600))
        self.assertEqual(reviews.schedule(4, 100, True), (0, 600))
        self.assertEqual(self.client.post('/review', json=dict(id=1,due=0,missed=False,elapsed_ms=-1)).status_code,422)

    def test_schedule(self):
        words = self.client.get('/review').json()['words']
        self.assertEqual(len(words), 1)
        self.assertEqual(words[0]['en'], 'Hi, hello')
        rating = dict(id=words[0]['id'], due=0, missed=False, elapsed_ms=2000)
        now = 1000000
        for stage, days in enumerate([1, 3, 7, 14, 30], 1):
            with patch.object(reviews, 'time', return_value=now):
                result = self.client.post('/review', json=rating).json()
                self.assertEqual(result['stage'], stage)
                self.assertEqual(result['due'], now + days * 86400)
                self.assertEqual(self.client.post('/review', json=rating).status_code, 409)
                now = rating['due'] = result['due']
                self.assertEqual(self.client.post('/review', json=rating).status_code, 409)
        self.assertEqual(self.client.get('/review').json()['words'][0]['stage'], reviews.LEARNED)
        other = self.client.get('/review', headers={'X-Learner': str(uuid4())})
        self.assertEqual(other.json()['words'][0]['stage'], 0)
        with patch.object(reviews, 'time', return_value=now):
            rating.pop('elapsed_ms')
            rating['missed'] = True
            result = self.client.post('/review', json=rating).json()
            self.assertEqual((result['stage'],result['due']), (0, now + 600))

    def test_sql_edit(self):
        self.client.post('/deck/update', json={'name':'One','content':'Bye,Tschuss'})
        self.assertEqual(len(self.client.get('/review').json()['words']), 2)
        self.assertEqual(self.client.get('/cards?deck=One').json()[0]['en'], 'Bye')
        with db.engine().begin() as conn, self.assertRaises(ValueError):
            migrate(conn, ([], [], [], 0))
