"""Copy matching bilingual examples from the old R2 line files without replacing existing examples."""
import json
from concurrent.futures import ThreadPoolExecutor

from sqlalchemy import select
from services.storage import r2_client as client, R2_BUCKET_NAME as bucket
from routers.reviews import examples, review_cards, reviewable
from services import postgres_store as db


def fetch():
    keys = [obj['Key'] for page in client.get_paginator('list_objects_v2').paginate(
        Bucket=bucket, Prefix=bucket + '/lines/')
        for obj in page.get('Contents', []) if obj['Key'].endswith('.json')]

    def read(key):
        data = json.load(client.get_object(Bucket=bucket, Key=key)['Body'])
        return data if isinstance(data, list) else data.get('items', [])

    with ThreadPoolExecutor(max_workers=8) as pool:
        return list(pool.map(read, keys))


def import_examples(groups):
    lines = {}
    for items in groups:
        for item in items:
            if not all(isinstance(item.get(k), str) and item[k].strip()
                       for k in ('de', 'en', 'line_de', 'line_en')):
                continue
            key = (item['de'].strip().lower(), item['en'].strip().lower())
            lines.setdefault(key, (item['line_de'].strip(), item['line_en'].strip()))
    with db.transaction(write=True) as conn:
        examples.create(conn, checkfirst=True)
        existing = set(conn.execute(select(examples.c.de, examples.c.en)))
        c = review_cards().c
        rows = []
        for de, en in conn.execute(select(c.de, c.en).distinct()):
            match = lines.get((de.lower(), en.lower()))
            if reviewable(de) and match and (de, en) not in existing:
                rows.append(dict(de=de, en=en, line_de=match[0], line_en=match[1]))
        if rows:
            conn.execute(examples.insert(), rows)
        saved = {(r.de, r.en): (r.line_de, r.line_en) for r in conn.execute(select(examples))}
        if any(saved[r['de'], r['en']] != (r['line_de'], r['line_en']) for r in rows):
            raise ValueError('Example verification failed')
        return len(rows)


if __name__ == '__main__':
    print('Added examples:', import_examples(fetch()))
