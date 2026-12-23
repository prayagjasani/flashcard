"""A failed read must never replace a stored library. No real storage is contacted."""
import json
import unittest
from io import BytesIO
from unittest.mock import patch

from botocore.exceptions import ClientError
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from routers import pdfs, stories, videos
from services import storage


class Storage:
    def __init__(self):
        self.files, self.broken = {}, False

    def get_object(self, Bucket, Key):
        if self.broken:
            raise ClientError({'Error': {'Code': 'SlowDown'}}, 'GetObject')
        if Key not in self.files:
            raise ClientError({'Error': {'Code': 'NoSuchKey'}}, 'GetObject')
        return {'Body': BytesIO(self.files[Key])}

    def put_object(self, Bucket, Key, Body, **_):
        self.files[Key] = Body

    def delete_object(self, Bucket, Key):
        self.files.pop(Key, None)

    def list_objects_v2(self, Bucket, Prefix, **_):
        return {'Contents': [{'Key': key} for key in self.files if key.startswith(Prefix)]}

    def load(self, key):
        return json.loads(self.files[key])


class LibrarySafetyTest(unittest.TestCase):
    def setUp(self):
        self.storage = Storage()
        for module in (pdfs, videos, stories, storage):
            for name, value in (('r2_client', self.storage), ('R2_BUCKET_NAME', 'test')):
                patcher = patch.object(module, name, value)
                patcher.start()
                self.addCleanup(patcher.stop)
        app = FastAPI()
        app.include_router(pdfs.router)
        app.include_router(videos.router)
        self.client = TestClient(app)
        self.index = pdfs._pdf_index_key()
        self.storage.files[self.index] = json.dumps([{'name': 'One', 'file': 'test/pdf/One.pdf', 'folder': 'A1'}, {'name': 'Two', 'file': 'test/pdf/Two.pdf'}]).encode()
        self.storage.files['test/pdf/One.pdf'] = b'%PDF'

    def folders(self):
        return {f['name']: f['parent'] for f in self.client.get('/pdf/folders').json()['folders']}

    def test_failed_read_changes_nothing(self):
        before = dict(self.storage.files)
        self.storage.broken = True
        calls = [('POST', '/pdf/folder/create', {'name': 'New'}), ('POST', '/pdf/folder/rename', {'old_name': 'A1', 'new_name': 'B1'}),
                 ('DELETE', '/pdf/folder/delete', {'name': 'A1'}), ('POST', '/pdf/folder/move', {'source': 'A1', 'target': 'B1'}),
                 ('DELETE', '/pdf/delete', {'name': 'One'}), ('POST', '/pdf/rename', {'old_name': 'One', 'new_name': 'Three'}),
                 ('POST', '/pdf/move', {'name': 'One', 'folder': 'B1'}), ('GET', '/videos', None), ('GET', '/pdf/folders', None)]
        for method, path, body in calls:
            with self.subTest(path=path):
                self.assertEqual(self.client.request(method, path, json=body).status_code, 503)
        with self.assertRaises(HTTPException):
            storage.get_stories_index()
        storage.update_stories_index({'deck': 'New'})
        self.assertEqual(self.storage.files, before)

    def test_folders_keep_their_place(self):
        self.client.post('/pdf/folder/create', json={'name': 'A1'})
        self.client.post('/pdf/folder/create', json={'name': 'Unit', 'parent': 'A1'})
        self.client.post('/pdf/folder/create', json={'name': 'Tests', 'parent': 'Unit'})
        self.assertEqual(self.folders(), {'A1': None, 'Unit': 'A1', 'Tests': 'Unit', 'Uncategorized': None})
        self.assertEqual(self.client.post('/pdf/folder/create', json={'name': 'A1'}).status_code, 409)
        self.assertEqual(self.client.post('/pdf/folder/rename', json={'old_name': 'Unit', 'new_name': 'A1'}).status_code, 409)
        self.client.post('/pdf/folder/rename', json={'old_name': 'A1', 'new_name': 'B1'})
        self.assertEqual(self.folders(), {'B1': None, 'Unit': 'B1', 'Tests': 'Unit', 'Uncategorized': None})
        self.assertEqual(self.storage.load(self.index)[0]['folder'], 'B1')
        self.client.request('DELETE', '/pdf/folder/delete', json={'name': 'Unit'})
        self.assertEqual(self.folders(), {'B1': None, 'Tests': 'B1', 'Uncategorized': None})
        self.client.request('DELETE', '/pdf/folder/delete', json={'name': 'B1'})
        self.assertEqual(self.folders(), {'Tests': None, 'Uncategorized': None})
        self.assertEqual([p['name'] for p in self.storage.load(self.index)], ['One', 'Two'])

    def test_folder_loops_open_at_the_top(self):
        self.assertIsNone(pdfs._parent('A', {'A': 'B', 'B': 'A'}, {'A', 'B'}))
        self.assertIsNone(pdfs._parent('A', {'A': 'Gone'}, {'A'}))

    def test_story_index_is_not_a_story(self):
        self.storage.files[storage.stories_index_key()] = b'[]'
        self.assertEqual(stories._rebuild_stories_index_internal(), [])


if __name__ == '__main__':
    unittest.main()
