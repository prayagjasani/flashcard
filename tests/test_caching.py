"""Saved results must save work without ever hiding a change. No real storage or database is contacted."""
import json
import unittest
from unittest.mock import patch

from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import Column, Integer, MetaData, Table, create_engine
from sqlalchemy.pool import QueuePool, StaticPool

from routers import cards, screens, stories, system
from scripts.migrate_csv import migrate
from services import postgres_store as db, storage
from services.cache import clear_cache
from tests.test_library_safety import Storage


class CountingStorage(Storage):
    def __init__(self):
        super().__init__()
        self.reads = []

    def get_object(self, Bucket, Key):
        self.reads.append(Key)
        return super().get_object(Bucket, Key)


class StorageCacheTest(unittest.TestCase):
    def setUp(self):
        clear_cache()
        self.storage = CountingStorage()
        for module in (cards, stories, storage, system):
            for name, value in (('r2_client', self.storage), ('R2_BUCKET_NAME', 'test')):
                self.enterContext(patch.object(module, name, value))
        app = FastAPI()
        for module in (cards, stories, screens, system):
            app.include_router(module.router)
        self.client = TestClient(app)

    def titles(self):
        return [story['deck'] for story in self.client.get('/stories/list').json()['stories']]

    def test_story_list_is_reused_but_never_hides_a_change(self):
        storage.update_stories_index({'deck': 'One', 'last_modified': '1'})
        self.assertEqual(self.titles(), ['One'])
        self.storage.reads.clear()
        self.assertEqual(self.titles(), ['One'])
        self.assertEqual(self.storage.reads, [])
        storage.update_stories_index({'deck': 'Two', 'last_modified': '2'})
        self.assertEqual(self.titles(), ['Two', 'One'])
        storage.remove_from_stories_index('One')
        self.assertEqual(self.titles(), ['Two'])

    def test_failed_story_list_is_not_kept(self):
        storage.update_stories_index({'deck': 'One'})
        self.storage.broken = True
        self.assertEqual(self.client.get('/stories/list').status_code, 503)
        self.storage.broken = False
        self.assertEqual(self.titles(), ['One'])

    def test_audio_is_created_once_and_kept_by_the_browser(self):
        with patch.object(cards, 'gTTS') as speech:
            speech.return_value.write_to_fp.side_effect = lambda out: out.write(b'sound')
            for _ in range(2):
                response = self.client.get('/tts?text=Hallo')
                self.assertEqual(response.content, b'sound')
                self.assertIn('max-age=2592000', response.headers['cache-control'])
            speech.assert_called_once()
            self.storage.broken = True
            response = self.client.get('/tts?text=Hallo')
            self.assertEqual(response.status_code, 500)
            self.assertNotIn('cache-control', response.headers)
            speech.assert_called_once()

    def test_only_versioned_files_are_kept(self):
        self.storage.files['test/pdf/One.pdf'] = b'%PDF'
        self.assertIn('immutable', self.client.get('/r2/get?key=test/pdf/One.pdf&v=2026').headers['cache-control'])
        self.assertNotIn('cache-control', self.client.get('/r2/get?key=test/pdf/One.pdf').headers)
        self.assertNotIn('cache-control', self.client.get('/r2/get?key=test/pdf/Gone.pdf&v=1').headers)

    def test_only_exact_build_files_are_kept(self):
        name = next(screens.REACT_ASSETS.glob('index-*.js')).name
        self.assertIn('immutable', self.client.get('/static/react/assets/' + name).headers['cache-control'])
        self.assertEqual(self.client.get('/static/react/assets/index-old.js').headers['cache-control'], 'no-cache')


class ConnectionTest(unittest.TestCase):
    def test_idle_connections_are_checked_or_replaced(self):
        engine = create_engine('sqlite://', poolclass=QueuePool, pool_size=1)
        self.addCleanup(engine.dispose)
        db.check_idle(engine)

        def connection():
            with engine.connect() as conn:
                return conn.connection.dbapi_connection

        with patch.object(db, 'time') as clock, patch.object(engine.dialect, 'do_ping', return_value=True) as ping:
            clock.return_value = 1000
            first = connection()
            clock.return_value += db.TRUST - 1
            self.assertIs(connection(), first)
            ping.assert_not_called()
            clock.return_value += db.TRUST + 1
            self.assertIs(connection(), first)
            ping.assert_called_once()
            ping.side_effect = OSError('closed by the server')
            clock.return_value += db.TRUST + 1
            second = connection()
            self.assertIsNot(second, first)
            clock.return_value += db.REPLACE + 1
            self.assertIsNot(connection(), second)

    def test_a_table_that_was_rolled_back_is_not_remembered(self):
        engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
        self.addCleanup(engine.dispose)
        self.enterContext(patch.object(db, 'engine', return_value=engine))
        with self.assertRaises(HTTPException):
            with db.transaction():
                pass
        with engine.begin() as conn:
            migrate(conn, ([], [], [], 0))
        extra = Table('extra', MetaData(), Column('id', Integer))
        with db.transaction(write=True) as conn:
            self.assertFalse(db.has_table(conn, 'extra'))
            extra.create(conn)
            self.assertTrue(db.has_table(conn, 'extra'))
            extra.drop(conn)
        with db.transaction() as conn:
            self.assertFalse(db.has_table(conn, 'extra'))


if __name__ == '__main__':
    unittest.main()
