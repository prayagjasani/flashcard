import time
import unittest
from io import BytesIO
from unittest.mock import MagicMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine, inspect
from sqlalchemy.pool import StaticPool

from routers import books, decks, reviews
from scripts.migrate_csv import migrate
from services import book_text, postgres_store as db

TEXT = 'Der kleine Hase sprang über den Zaun. Er sah seine Mutter.'
FOUND = {'words': [
    {'de': 'der Hase', 'en': 'the hare', 'form': 'Hase', 'sentence': 0},
    {'de': 'springen', 'en': 'to jump', 'form': 'sprang', 'sentence': 1},
    {'de': 'die Mutter', 'en': 'mother', 'form': 'Mutter', 'sentence': 1},
    {'de': 'über', 'en': 'over', 'form': 'über', 'sentence': 0},
    {'de': 'der Hase', 'en': 'the rabbit', 'form': 'Hase', 'sentence': 0},
    {'de': 'der Drache', 'en': 'the dragon', 'form': 'Drache', 'sentence': 0}, None,
], 'translations': {'0': 'The little hare jumped over the fence.', '1': 'He saw his mother.'}}


class Now:
    def submit(self, run, *args):
        run(*args)


class BookTests(unittest.TestCase):
    def setUp(self):
        engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
        self.engine = engine
        self.addCleanup(engine.dispose)
        self.files = {}
        store = MagicMock()
        store.put_object.side_effect = lambda **k: self.files.__setitem__(k['Key'], k['Body'])
        store.get_object.side_effect = lambda **k: {'Body': BytesIO(self.files[k['Key']])}
        store.delete_object.side_effect = lambda **k: self.files.pop(k['Key'])
        store.get_paginator.return_value.paginate.side_effect = lambda **k: [
            {'Contents': [{'Key': key} for key in list(self.files) if key.startswith(k['Prefix'])]}]
        self.enterContext(patch.object(db, 'engine', return_value=engine))
        self.enterContext(patch('services.audio.background_audio_generation'))
        self.enterContext(patch.object(books, 'r2_client', store))
        self.enterContext(patch.object(books, 'R2_BUCKET_NAME', 'test'))
        self.enterContext(patch.object(books, 'get_executor', return_value=Now()))
        self.ocr = self.enterContext(patch('services.ai.read_page_image', return_value=TEXT))
        self.ai = self.enterContext(patch('services.ai.find_page_words', return_value=FOUND))
        books._failed.clear()
        with engine.begin() as conn:
            migrate(conn, ([], [], [], 0))
            db.metadata.drop_all(conn, tables=books.TABLES)
        app = FastAPI()
        for router in (books.router, reviews.router, decks.router):
            app.include_router(router)
        self.client = TestClient(app)

    def add(self, count=2):
        out = BytesIO()
        images = [Image.new('RGB', (600, 800), 'white') for _ in range(count)]
        images[0].save(out, format='PDF', save_all=True, append_images=images[1:])
        response = self.client.post('/api/books', data={'name': 'Mein  Buch'}, files={'file': ('b.pdf', out.getvalue(), 'application/pdf')})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    def page(self, book, number=1):
        path = f"/api/books/{book['id']}/pages/{number}"
        self.client.post(path + '/prepare')
        return self.client.get(path).json()

    def test_tables_are_created_with_the_first_book(self):
        self.assertEqual(self.client.get('/api/books').json(), [])
        self.assertEqual(self.client.get('/api/books/1/pages/1').status_code, 404)
        self.assertFalse(inspect(self.engine).has_table('fc_books'))
        self.assertEqual(self.add(), {'id': 1, 'name': 'Mein Buch', 'pages': 2, 'page': 1})
        self.assertEqual(len(self.client.get('/api/books').json()), 1)

    def test_only_the_requested_page_is_processed_once(self):
        book = self.add()
        self.assertEqual(self.client.get('/api/books/1/pages/1').json()['status'], 'missing')
        page = self.page(book)
        self.assertEqual([(w['de'], w['sentence']) for w in page['words']], [('der Hase', 0), ('springen', 0), ('die Mutter', 1)])
        self.assertEqual(page['sentences'][1], {'de': 'Er sah seine Mutter.', 'en': 'He saw his mother.', 'paragraph': 0})
        self.assertFalse(page['opened'])
        self.page(book)
        self.ai.assert_called_once()
        self.assertEqual(self.client.get('/api/books/1/pages/2').json()['status'], 'missing')
        self.assertEqual(self.client.get('/api/books/1/pages/1/image').headers['content-type'], 'image/jpeg')
        self.assertEqual(self.client.get('/api/books/1/pages/3').status_code, 404)

    def test_answering_each_word_once_opens_the_page(self):
        book = self.add()
        page = self.page(book)
        # Words join the daily review only when they are studied.
        self.assertEqual(self.client.get('/review').json()['words'], [])
        first, *rest = page['words']
        post = lambda word, missed: self.client.post(f"/api/book-words/{word['id']}", json={'missed': missed, 'elapsed_ms': 2000})
        self.assertEqual(post(first, True).json(), {'done': False})
        card, = self.client.get('/review').json()['words']
        self.assertEqual((card['de'], card['stage'], card['line_de']), ('der Hase', 0, 'Der kleine Hase sprang über den Zaun.'))
        # The quick repeat completes the word but keeps its ten minute review.
        self.assertEqual(post(first, False).json(), {'done': True})
        self.assertEqual(self.client.get('/review').json()['words'][0]['due'], card['due'])
        for word in rest:
            self.assertFalse(self.client.get('/api/books/1/pages/1').json()['opened'])
            post(word, False)
        self.assertTrue(self.client.get('/api/books/1/pages/1').json()['opened'])
        self.assertEqual(self.client.get('/decks').json()[0]['name'], 'Book_Mein_Buch')
        self.assertEqual(len(self.client.get('/review').json()['words']), 3)
        # The next page contains the same words, so it opens at once.
        self.assertTrue(self.page(book, 2)['opened'])

    def test_known_words_are_skipped_and_keep_their_card(self):
        self.client.post('/deck/create', json={'name': 'Tiere', 'data': 'hare,Hase'})
        word, = self.client.get('/review').json()['words']
        book = self.add()
        self.assertEqual([w['done'] for w in self.page(book)['words']], [False] * 3)
        self.client.post('/review', json={'id': word['id'], 'due': 0, 'missed': False, 'elapsed_ms': 2000})
        page = self.client.get('/api/books/1/pages/1').json()
        self.assertEqual([(w['de'], w['en'], w['done']) for w in page['words']][0], ('Hase', 'hare', True))

    def test_failures_can_be_retried(self):
        book = self.add()
        self.ai.return_value = None
        self.assertEqual(self.page(book)['status'], 'failed')
        self.ai.return_value = FOUND
        self.assertEqual(self.page(book)['status'], 'ready')
        self.assertEqual(self.client.post('/api/books', data={'name': 'x'}, files={'file': ('b.pdf', b'nope')}).status_code, 400)

    def test_page_without_words_opens(self):
        self.ocr.return_value = ''
        page = self.page(self.add())
        self.assertTrue(page['opened'])
        self.ai.assert_not_called()

    def test_deleting_a_book_keeps_studied_words(self):
        word = self.page(self.add())['words'][0]
        self.client.post(f"/api/book-words/{word['id']}", json={'missed': False, 'elapsed_ms': 2000})
        self.assertEqual(self.client.delete('/api/books/1').status_code, 200)
        self.assertEqual(self.client.get('/api/books').json(), [])
        self.assertEqual(self.files, {})
        self.assertEqual(len(self.client.get('/review').json()['words']), 1)

    def test_page_text(self):
        raw = ('12\r\nHerr Dr. Müller kam am 3. Oktober nach Hause und freute sich sehr dar-\r\nüber. „Guten Abend!“, sagte er.\r\n'
               'Dann war es still, z. B. im gan\ufffe\r\nzen Garten und auch in den Straßen.\r\n')
        self.assertEqual([s['de'] for s in book_text.page_sentences(raw)], [
            'Herr Dr. Müller kam am 3. Oktober nach Hause und freute sich sehr darüber.', '„Guten Abend!“, sagte er.',
            'Dann war es still, z. B. im ganzen Garten und auch in den Straßen.'])
        self.assertEqual(book_text.page_sentences(''), [])


if __name__ == '__main__':
    unittest.main()
