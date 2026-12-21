from concurrent.futures import ThreadPoolExecutor
from services.storage import r2_client as client, R2_BUCKET_NAME as bucket
import argparse
from routers.reviews import reviews  # Register progress for new installations.
import json
from sqlalchemy import select, text
from services import postgres_store as db
from utils import safe_deck_name

def snapshot():
    def inventory():
        return {o['Key']:o['ETag'] for prefix in ('csv/', 'folders/', 'order/decks/')
                for page in client.get_paginator('list_objects_v2').paginate(Bucket=bucket,Prefix=bucket+'/'+prefix)
                for o in page.get('Contents',[]) if o['Key'].endswith(('.csv','.json'))}
    keys = inventory()
    def read(key):
        return client.get_object(Bucket=bucket,Key=key,IfMatch=keys[key])['Body'].read().decode('utf-8-sig')
    with ThreadPoolExecutor(max_workers=10) as pool:
        data = dict(zip((k[len(bucket)+1:] for k in keys),pool.map(read,keys)))
    if keys != inventory():
        raise ValueError('R2 changed during snapshot')
    return data

def prepare(data):
    index = json.loads(data['csv/index.json'])
    names = json.loads(data['folders/index.json'])
    parents = json.loads(data['folders/parents.json'])
    files = {k for k in data if k.endswith('.csv')}
    expected = {'csv/'+d['name']+'.csv' for d in index}
    if not files or files != expected or len(files) != len(index):
        raise ValueError('Missing, duplicate or unindexed CSV decks')
    folders = [n for n in names if n != 'Uncategorized']
    ids = {n:i for i,n in enumerate(folders, 1)}
    if len(ids) != len(folders) or not parents.keys() <= ids.keys():
        raise ValueError('Invalid folder index')
    for n in folders + [d['name'] for d in index]:
        if not n or safe_deck_name(n) != n:
            raise ValueError(f'Unsupported name {n!r}')
    fs = []
    for n in folders:
        seen = set()
        current = n
        while current:
            if current in seen or current not in ids:
                raise ValueError('Invalid folder hierarchy')
            seen.add(current)
            current = parents.get(current)
        fs.append(dict(id=ids[n], name=n, position=names.index(n),
                       parent_id=ids[parents[n]] if parents.get(n) else None))
    ds, cards = [], []
    index.sort(key=lambda d:d.get('last_modified') or '', reverse=True)
    for i,d in enumerate(index, 1):
        name = d['name']
        key = 'csv/'+name+'.csv'
        if d['file'] not in (key, bucket+'/'+key):
            raise ValueError('Mismatched CSV filename')
        scope = d.get('folder') or 'Uncategorized'
        order = json.loads(data.get('order/decks/'+scope+'.json','[]'))
        pos = order.index(name) if name in order else len(order)+i
        ds.append(dict(id=i, name=name, position=pos, last_modified=d.get('last_modified'),
                       folder_id=None if scope=='Uncategorized' else ids[scope]))
        for j,row in enumerate(db.parse_csv(data[key])):
            cards.append(dict(deck_id=i, position=j, **row))
    return fs, ds, cards, names.index('Uncategorized') if 'Uncategorized' in names else len(names)


def verify(conn, source):
    fs, ds, cards, virtual = source
    for table, rows, order in [(db.folders,fs,[db.folders.c.id]), (db.decks,ds,[db.decks.c.id]),
                               (db.cards,cards,[db.cards.c.deck_id,db.cards.c.position])]:
        columns = list(table.c) if table is not db.cards else list(table.c)[1:]
        actual = conn.execute(select(*columns).order_by(*order)).mappings().all()
        if actual != rows:
            raise ValueError(f'Verification failed for {table.name}')
    if conn.scalar(select(db.state.c.value).where(db.state.c.key=='uncategorized_position')) != str(virtual):
        raise ValueError('Folder order mismatch')


def migrate(conn, source):
    if conn.dialect.name == 'postgresql':
        conn.execute(text('SELECT pg_advisory_xact_lock(74318021)'))
    db.metadata.create_all(conn)
    for table in db.metadata.tables.values():
        if conn.execute(select(table).limit(1)).first():
            raise ValueError('Refusing to overwrite existing SQL data')
    fs, ds, cards, virtual = source
    def depth(row):
        parent = row['parent_id']
        level = 0
        while parent:
            level += 1
            parent = fs[parent-1]['parent_id']
        return level

    for table, rows in [(db.folders,sorted(fs,key=depth)),(db.decks,ds),(db.cards,cards)]:
        if rows:
            conn.execute(table.insert(), rows)
    if conn.dialect.name == 'postgresql':
        for table in (db.folders,db.decks):
            conn.execute(text(f"SELECT setval(pg_get_serial_sequence('{table.name}','id'), coalesce(max(id),0)+1,false) FROM {table.name}"))
    conn.execute(db.state.insert().values(key='uncategorized_position',value=str(virtual)))
    verify(conn, source)
    conn.execute(db.state.insert().values(key='ready',value='1'))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Read R2 and validate all decks. Writes require --apply.')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--apply', action='store_true')
    mode.add_argument('--verify', action='store_true')
    args = parser.parse_args()
    source = prepare(snapshot())
    print('Folders, decks, cards:', *(len(rows) for rows in source[:3]), flush=True)
    if args.apply:
        with db.engine().begin() as conn:
            migrate(conn, source)
    if args.apply or args.verify:
        with db.transaction() as conn:
            verify(conn, source)
        print('Verified committed SQL data')
