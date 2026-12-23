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
        self.client = TestClient(app)
        for name in ['One', 'Two']:
            response = self.client.post('/deck/create', json={'name': name, 'data': '"Hi, hello",Hallo'})
            self.assertEqual(response.status_code, 200)

    def test_sentences_and_exercises_are_not_reviewed(self):
        data = ('should I wait?,Soll ich warten?\ngood morning,guten Morgen\n'
                'the table,der Tisch\nto hurry,sich beeilen\nwait,auf/A')
        self.client.post('/deck/create', json={'name': 'Mixed', 'data': data})
        words = self.client.get('/review').json()['words']
        self.assertEqual({w['de'] for w in words}, {'Hallo', 'guten Morgen', 'der Tisch', 'sich beeilen'})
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
        for ms, delay in [(6000,86400),(6001,43200),(10000,43200),(10001,21600),(30000,21600)]:
            self.assertEqual(reviews.schedule(0, ms, False), (1, delay))
        self.assertEqual(reviews.schedule(0, 30001, False), (0, 3600))
        for stage, days in enumerate(reviews.DAYS, 1):
            self.assertEqual(reviews.schedule(stage, 30001, False), (stage, days * 21600))
        self.assertEqual(reviews.schedule(4, 100, True), (0, 600))
        self.assertEqual(self.client.post('/review', json=dict(id=1,due=0,missed=False,elapsed_ms=-1)).status_code,422)

    def test_examples_are_cached_and_never_graded(self):
        word, = self.client.get('/review').json()['words']
        path = f"/review/{word['id']}/example"
        line = dict(de='Hallo', en='Hi, hello', line_de='Hallo, wie geht es dir?', line_en='Hi, how are you?')
        with patch('services.ai.generate_lines', return_value=[line]) as generate:
            self.assertEqual(self.client.post(path).json(), line)
            self.assertEqual(self.client.post(path).json(), line)
            generate.assert_called_once()
        updated, = self.client.get('/review').json()['words']
        self.assertEqual(updated, {**word, **line})

    def test_lines_are_created_together_and_only_once(self):
        self.client.post('/deck/create', json={'name': 'Batch', 'data': 'the table,der Tisch\nthe dog,der Hund\nwait,auf/A'})
        with db.transaction() as conn:
            ids = list(conn.scalars(db.select(db.cards.c.id)))
        def generate(pairs):
            return [dict(p, line_de=p['de'] + '!', line_en=p['en'] + '!') for p in pairs if p['de'] != 'der Hund'] + [
                None, dict(de='fremd', en='foreign', line_de='x', line_en='y')]
        with patch('services.ai.generate_lines', side_effect=generate) as ai:
            lines = self.client.post('/review/examples', json={'ids': ids}).json()['lines']
            self.assertEqual({line['line_de'] for line in lines}, {'Hallo!', 'der Tisch!'})
            ai.assert_called_once()
            self.assertEqual([p['de'] for p in ai.call_args.args[0]], ['Hallo', 'der Tisch', 'der Hund'])
            # Only the line that failed is requested again.
            self.client.post('/review/examples', json={'ids': ids})
            self.assertEqual([p['de'] for p in ai.call_args.args[0]], ['der Hund'])
        saved = {w['de']: w['line_de'] for w in self.client.get('/review').json()['words']}
        self.assertEqual(saved, {'Hallo': 'Hallo!', 'der Tisch': 'der Tisch!', 'der Hund': None})
        self.assertEqual(self.client.post('/review/examples', json={'ids': list(range(21))}).status_code, 422)

    def test_colors_match_real_words_and_are_saved(self):
        from sqlalchemy import inspect
        self.client.post('/deck/create', json={'name': 'Colors', 'data': 'to start,anfangen'})
        with db.transaction(write=True) as conn:
            reviews.line_pairs.drop(conn)
            for de, en, a, b in [('Hallo', 'Hi, hello', 'Hallo, Anna!', 'Hello, Anna!'),
                                 ('anfangen', 'to start', 'Der Kurs fängt heute an.', 'The course starts today.')]:
                conn.execute(reviews.examples.insert().values(de=de, en=en, line_de=a, line_en=b))
        ids = [w['id'] for w in self.client.get('/review').json()['words']]
        found = {'0': [{'de': 'Hallo', 'en': 'Hello'}, {'de': ['Bob'], 'en': ['Bob']}, None], '1': [
            {'de': ['Kurs'], 'en': ['course']}, {'de': ['fängt', 'an'], 'en': ['starts']}, {'de': ['heut'], 'en': ['today']}]}
        with patch('services.ai.match_translations', return_value={}) as ai:
            self.assertEqual(self.client.post('/review/colors', json={'ids': ids}).json(), {'colors': []})
            ai.return_value = found
            expected = {'colors': [
                {'id': ids[0], 'pairs': [{'de': ['Hallo'], 'en': ['Hello']}]},
                {'id': ids[1], 'pairs': [{'de': ['Kurs'], 'en': ['course']}, {'de': ['fängt', 'an'], 'en': ['starts']}]}]}
            self.assertEqual(self.client.post('/review/colors', json={'ids': ids}).json(), expected)
            self.assertEqual(self.client.post('/review/colors', json={'ids': ids}).json(), expected)
            self.assertEqual(ai.call_count, 2)
        with db.transaction() as conn:
            self.assertTrue(inspect(conn).has_table('fc_line_pairs'))

    def test_import_only_matches_the_correct_translation(self):
        from scripts.import_examples import import_examples
        line = dict(de='Hallo', en='Hi, hello', line_de='Hallo zusammen!', line_en='Hello everyone!')
        self.assertEqual(import_examples([[dict(line, en='wrong')]]), 0)
        self.assertEqual(import_examples([[line]]), 1)
        self.assertEqual(import_examples([[line]]), 0)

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
        self.assertEqual(other.json()['words'][0]['stage'], reviews.LEARNED)
        with patch.object(reviews, 'time', return_value=now):
            rating.pop('elapsed_ms')
            rating['missed'] = True
            result = self.client.post('/review', json=rating).json()
            self.assertEqual((result['stage'],result['due']), (0, now + 600))

    def test_shared_devices_preserve_legacy_progress(self):
        with db.transaction(write=True) as conn:
            for stage, due in [(1, 900), (3, 300), (3, 500)]:
                conn.execute(reviews.reviews.insert().values(
                    learner=str(uuid4()), de='Hallo', en='Hi, hello', stage=stage, due=due))
        phone = TestClient(self.client.app, headers={'X-Learner': str(uuid4())})
        word, = phone.get('/review').json()['words']
        self.assertEqual((word['stage'], word['due']), (3, 500))
        payload = dict(id=word['id'], due=500, missed=True)
        with patch.object(reviews, 'time', return_value=1000):
            self.assertEqual(phone.post('/review', json=payload).status_code, 200)
            self.assertEqual(self.client.post('/review', json=payload).status_code, 409)
        saved, = self.client.get('/review').json()['words']
        self.assertEqual((saved['stage'], saved['due']), (0, 1600))
        with db.transaction() as conn:
            self.assertEqual(len(conn.execute(db.select(reviews.reviews)).all()), 4)

    def test_phrases_are_reviewable(self):
        for text in ['das Café', 'guten Morgen', 'auf Wiedersehen', 'zu Hause', 'Rad fahren',
                     'der Arzt / die Ärztin', 'das Haus, Häuser', 'die Frau, -en', 'sich freuen auf',
                     'Tschüss!', "Wie geht's?", 'es gibt', 'die E-Mail', '(sich) beeilen']:
            self.assertTrue(reviews.reviewable(text), text)
        for text in ['Soll ich warten?', 'Ich gehe nach Hause', 'Das ist gut.', 'auf/A', 'warten auf / Akk',
                     'warten ___ den Bus', 'am Wochenende mit den Freunden kochen', '123', '']:
            self.assertFalse(reviews.reviewable(text), text)

    def test_corrections_keep_progress(self):
        def update(content):
            self.assertEqual(self.client.post('/deck/update', json={'name': 'Fix', 'content': content}).status_code, 200)
            return {(w['de'], w['en']): (w['stage'], w['due']) for w in self.client.get('/review').json()['words']}
        self.client.post('/deck/create', json={'name': 'Fix', 'data': 'the hous,das Haus\nthe dog,der Hnud\nthe tre,der Bam\nto go,gehen'})
        with patch.object(reviews, 'time', return_value=1000):
            for w in self.client.get('/review').json()['words']:
                self.client.post('/review', json=dict(id=w['id'], due=0, missed=False, elapsed_ms=2000))
        done = (1, 87400)
        # English typo, German typo, both sides, and a different word altogether.
        words = update('the house,das Haus\nthe dog,der Hund\nthe tree,der Baum\nto go,laufen')
        self.assertEqual([words[k] for k in [('das Haus', 'the house'), ('der Hund', 'the dog'), ('der Baum', 'the tree')]], [done] * 3)
        self.assertEqual(words[('laufen', 'to go')], (0, 0))
        # Removing a row and correcting another in one save.
        words = update('the big house,das Haus\nthe tree,der Baum')
        self.assertEqual(words[('das Haus', 'the big house')], done)
        self.assertEqual(words[('der Baum', 'the tree')], done)

    def test_correction_never_overwrites_existing_progress(self):
        self.client.post('/deck/create', json={'name': 'Other', 'data': 'bye,Tschüs'})
        with db.transaction(write=True) as conn:
            for de, stage in [('Tschüs', 1), ('Tschüss', 4)]:
                conn.execute(reviews.reviews.insert().values(learner='personal', de=de, en='bye', stage=stage, due=500))
        self.client.post('/deck/update', json={'name': 'Other', 'content': 'bye,Tschüss'})
        words = self.client.get('/review').json()['words']
        self.assertEqual(next(w['stage'] for w in words if w['de'] == 'Tschüss'), 4)

    def test_editor_never_overwrites_unseen_changes(self):
        seen = '"Hi, hello",Hallo'
        save = lambda content, previous=None: self.client.post('/deck/update', json={'name': 'One', 'content': content, 'previous': previous}).status_code
        self.assertEqual(save(seen + '\nBye,Tschüss', seen), 200)
        self.assertEqual(save(seen + '\nBread,Brot', seen), 409)
        self.assertEqual([c['de'] for c in self.client.get('/cards?deck=One').json()], ['Hallo', 'Tschüss'])
        self.assertEqual(save('', seen + '\nBye,Tschüss'), 200)
        self.assertEqual(self.client.get('/cards?deck=One').json(), [])
        self.assertEqual({d['name']: d['count'] for d in self.client.get('/decks').json()}, {'One': 0, 'Two': 1})

    def test_decks_name_their_saved_folder(self):
        with db.transaction() as conn:
            conn.execute(db.folders.insert(), [dict(id=1, name='A2', parent_id=None), dict(id=2, name='Haus', parent_id=1)])
            conn.execute(db.update(db.decks).where(db.decks.c.name == 'One').values(folder_id=2))
        self.assertEqual({d['name']: d['folder'] for d in self.client.get('/decks').json()}, {'One': 'A2/Haus', 'Two': ''})

    def test_deck_names_stay_unique(self):
        self.assertEqual(self.client.post('/deck/create', json={'name': 'One', 'data': 'a,b'}).status_code, 409)
        rename = lambda new: self.client.post('/deck/rename', json={'old_name': 'One', 'new_name': new}).status_code
        self.assertEqual([rename('Two'), rename('One'), rename('Three')], [409, 200, 200])

    def test_sql_edit(self):
        self.client.post('/deck/update', json={'name':'One','content':'Bye,Tschuss'})
        self.assertEqual(len(self.client.get('/review').json()['words']), 2)
        self.assertEqual(self.client.get('/cards?deck=One').json()[0]['en'], 'Bye')
        with db.engine().begin() as conn, self.assertRaises(ValueError):
            migrate(conn, ([], [], [], 0))
