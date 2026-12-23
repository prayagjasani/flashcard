import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from io import BytesIO

from fastapi import APIRouter, HTTPException, UploadFile, File, Form
from botocore.exceptions import ClientError
from PIL import Image
try:
    import pypdfium2 as pdfium
except Exception:  # pragma: no cover
    pdfium = None

from models import (
    PdfRename,
    PdfDelete,
    PdfMove,
    PdfOrderUpdate,
    PdfFolderCreate,
    PdfFolderRename,
    PdfFolderDelete,
    PdfFolderMove,
)
from services.storage import load_json, r2_client, R2_BUCKET_NAME, order_pdfs_key as _order_pdfs_key
from services.cache import get_cached, set_cached, invalidate_cache
from utils import safe_deck_name as _safe_name


router = APIRouter()

PDF_ORDER_CACHE_TTL = 30
PDF_UPLOAD_MAX_BYTES = 25 * 1024 * 1024
_PDF_RENDER_LOCK = threading.Lock()


def _pdf_index_key() -> str:
    return f"{R2_BUCKET_NAME}/pdf/index.json"


def _pdf_folders_index_key() -> str:
    return f"{R2_BUCKET_NAME}/pdf/folders/index.json"


def _pdf_parents_key() -> str:
    return f"{R2_BUCKET_NAME}/pdf/folders/parents.json"


def _read(key: str, default=None):
    return load_json(r2_client, R2_BUCKET_NAME, key, [] if default is None else default)


def _folder_names() -> list[str]:
    return [x for x in _read(_pdf_folders_index_key()) if isinstance(x, str)]


def _write(key: str, value) -> None:
    r2_client.put_object(
        Bucket=R2_BUCKET_NAME, Key=key, Body=json.dumps(value).encode("utf-8"), ContentType="application/json"
    )


def _thumb_key(name: str) -> str:
    return f"{R2_BUCKET_NAME}/pdf/thumbs/{name}.jpg"


def _build_thumb(content: bytes, safe_name: str) -> str | None:
    if not r2_client or not R2_BUCKET_NAME or pdfium is None:
        return None
    if not content:
        return None
    try:
        # PDFium rendering is serialized; large pages must not allocate huge bitmaps.
        with _PDF_RENDER_LOCK:
            with pdfium.PdfDocument(BytesIO(content)) as doc:
                if len(doc) == 0:
                    return None
                with closing(doc[0]) as page:
                    width, height = page.get_size()
                    scale = min(3.0, 1024 / max(width, height, 1))
                    with closing(page.render(scale=scale)) as bitmap:
                        with bitmap.to_pil() as image:
                            image.thumbnail((1024, 1024), Image.LANCZOS)
                            with BytesIO() as buf:
                                image.save(buf, format="JPEG", quality=90)
                                data = buf.getvalue()
        key = _thumb_key(safe_name)
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=key,
            Body=data,
            ContentType="image/jpeg",
        )
        return key
    except Exception:
        return None


def _parent(name: str, parents: dict, known: set[str]) -> str | None:
    """The folder that holds this one, or None at the top level or in a loop."""
    parent, visited = parents.get(name), {name}
    while parent in known and parent not in visited:
        visited.add(parent)
        parent = parents.get(parent)
    return parents.get(name) if parent not in visited and parents.get(name) in known else None


@router.get("/pdf/folders")
def get_pdf_folders():
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    # Three small files, read at the same time. The shared executor may be busy with audio.
    with ThreadPoolExecutor(max_workers=3) as pool:
        pdf_files, index_names, parents = pool.map(lambda read: read(), (
            lambda: _read(_pdf_index_key()), _folder_names, lambda: _read(_pdf_parents_key(), {})))
    pdf_index = [d for d in pdf_files if isinstance(d, dict)]
    counts: dict[str, int] = {}
    folders_from_pdfs: set[str] = set()
    for d in pdf_index:
        f = d.get("folder") or "Uncategorized"
        if not isinstance(f, str):
            continue
        folders_from_pdfs.add(f)
        counts[f] = counts.get(f, 0) + 1
    ordered: list[dict] = []
    seen: set[str] = set()
    for name in index_names:
        if name in seen:
            continue
        ordered.append({"name": name, "count": counts.get(name, 0), "parent": None})
        seen.add(name)
    for name in sorted(folders_from_pdfs):
        if name in seen:
            continue
        ordered.append({"name": name, "count": counts.get(name, 0), "parent": None})
        seen.add(name)
    if "Uncategorized" not in seen:
        ordered.append({"name": "Uncategorized", "count": counts.get("Uncategorized", 0), "parent": None})
    for folder in ordered:
        folder["parent"] = _parent(folder["name"], parents, seen)
    return {"folders": ordered}


def _folder(value: str) -> str:
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    name = _safe_name(value)
    if not name:
        raise HTTPException(status_code=400, detail="Folder name required")
    return name


def _refile(source: str, target: str | None) -> None:
    """Move every PDF from one folder to another, or out of all folders."""
    items = _read(_pdf_index_key())
    moved = [d for d in items if isinstance(d, dict) and (d.get("folder") or "Uncategorized") == source]
    for d in moved:
        if target and target != "Uncategorized":
            d["folder"] = target
        else:
            d.pop("folder", None)
    if moved:
        _write(_pdf_index_key(), items)


@router.post("/pdf/folder/create")
def pdf_folder_create(payload: PdfFolderCreate):
    name = _folder(payload.name)
    names = _folder_names()
    if name in names or name == "Uncategorized":
        raise HTTPException(409, "You already have a folder with this name.")
    parent = _safe_name(payload.parent) if payload.parent else None
    if parent:
        parents = _read(_pdf_parents_key(), {})
        parents[name] = parent
        _write(_pdf_parents_key(), parents)
    _write(_pdf_folders_index_key(), [*names, name])
    invalidate_cache("pdfs:")
    return {"ok": True, "name": name, "parent": parent}


@router.post("/pdf/folder/rename")
def pdf_folder_rename(payload: PdfFolderRename):
    old, new = _folder(payload.old_name), _folder(payload.new_name)
    names, parents = _folder_names(), _read(_pdf_parents_key(), {})
    if old != new:
        if new in names or new == "Uncategorized":
            raise HTTPException(409, "You already have a folder with this name.")
        # The new name is listed first, so an interruption leaves an extra folder, not lost PDFs.
        _write(_pdf_folders_index_key(), [new if x == old else x for x in names] if old in names else [*names, new])
        _refile(old, new)
        if old in parents or old in parents.values():
            _write(_pdf_parents_key(), {(new if k == old else k): (new if v == old else v) for k, v in parents.items()})
    invalidate_cache("pdfs:")
    return {"ok": True, "old_name": old, "new_name": new}


@router.delete("/pdf/folder/delete")
def pdf_folder_delete(payload: PdfFolderDelete):
    name = _folder(payload.name)
    names, parents = _folder_names(), _read(_pdf_parents_key(), {})
    _refile(name, None)
    if name in parents or name in parents.values():
        # Folders inside the deleted one move up to where it was.
        up = parents.pop(name, None)
        parents = {k: (up if v == name else v) for k, v in parents.items()}
        _write(_pdf_parents_key(), {k: v for k, v in parents.items() if v and v != k})
    _write(_pdf_folders_index_key(), [x for x in names if x != name])
    invalidate_cache("pdfs:")
    return {"ok": True, "deleted": name}


@router.post("/pdf/folder/move")
def pdf_folder_move(payload: PdfFolderMove):
    source = _folder(payload.source)
    target = _safe_name(payload.target) if payload.target else None
    names = _folder_names()
    if target and target not in names and target != "Uncategorized":
        _write(_pdf_folders_index_key(), [*names, target])
    _refile(source, target)
    invalidate_cache("pdfs:")
    return {"ok": True, "source": source, "target": target}


@router.get("/pdfs")
def list_pdfs():
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    try:
        obj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=_pdf_index_key())
        data = obj["Body"].read().decode("utf-8")
        parsed = json.loads(data)
        if isinstance(parsed, list):
            items = []
            for d in parsed:
                if isinstance(d, dict):
                    name = d.get("name")
                    file = d.get("file")
                    folder = d.get("folder")
                    lm = d.get("last_modified")
                    thumb = d.get("thumb")
                    if name and file and file.lower().endswith(".pdf"):
                        items.append(
                            {
                                "name": name,
                                "file": file,
                                "folder": folder,
                                "last_modified": lm,
                                "thumb": thumb,
                            }
                        )
            # Avoid listing every object in R2 just to backfill timestamps on
            # legacy index entries. New uploads write last_modified directly
            # into the index; entries without it retain their index order below.
            items.sort(key=lambda x: x.get("last_modified") or "", reverse=True)
            return items
        return []
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code in ("404", "NoSuchKey", "NotFound"):
            return []
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/pdf/upload")
def upload_pdf(
    name: str = Form(...),
    folder: str | None = Form(None),
    file: UploadFile = File(...),
):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    safe_name = _safe_name(name)
    if not safe_name:
        raise HTTPException(status_code=400, detail="PDF name required")
    # A sync FastAPI endpoint runs blocking rendering and R2 I/O in its worker pool.
    content = file.file.read(PDF_UPLOAD_MAX_BYTES + 1)
    if len(content) > PDF_UPLOAD_MAX_BYTES:
        raise HTTPException(status_code=413, detail="PDF exceeds 25 MB")
    if not content:
        raise HTTPException(status_code=400, detail="Empty PDF")
    index_key = _pdf_index_key()
    items = _read(index_key)
    key = f"{R2_BUCKET_NAME}/pdf/{safe_name}.pdf"
    thumb_key = _build_thumb(content, safe_name)
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=key,
            Body=content,
            ContentType="application/pdf",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    now_iso = datetime.now(timezone.utc).isoformat()
    safe_folder = _safe_name(folder) if folder else None
    updated = False
    for d in items:
        if isinstance(d, dict) and d.get("name") == safe_name:
            d["file"] = key
            if thumb_key:
                d["thumb"] = thumb_key
            if safe_folder:
                d["folder"] = safe_folder
            elif "folder" in d:
                d.pop("folder", None)
            d["last_modified"] = now_iso
            updated = True
            break
    if not updated:
        entry = {"name": safe_name, "file": key, "last_modified": now_iso}
        if thumb_key:
            entry["thumb"] = thumb_key
        if safe_folder:
            entry["folder"] = safe_folder
        items.append(entry)
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=index_key,
            Body=json.dumps(items).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    scope = _safe_name(folder) if folder else "root"
    invalidate_cache(f"pdfs:order:{scope}")
    return {"ok": True, "name": safe_name, "file": key, "folder": safe_folder}


@router.post("/pdf/rename")
def rename_pdf(payload: PdfRename):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    old = _safe_name(payload.old_name)
    new = _safe_name(payload.new_name)
    if not old or not new:
        raise HTTPException(status_code=400, detail="PDF name required")
    if old == new:
        raise HTTPException(status_code=400, detail="New name must be different")
    index_key = _pdf_index_key()
    items = _read(index_key)
    old_key = f"{R2_BUCKET_NAME}/pdf/{old}.pdf"
    new_key = f"{R2_BUCKET_NAME}/pdf/{new}.pdf"
    try:
        r2_client.head_object(Bucket=R2_BUCKET_NAME, Key=new_key)
        raise HTTPException(status_code=400, detail="Target PDF already exists")
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code not in ("404", "NoSuchKey", "NotFound"):
            raise HTTPException(status_code=500, detail=str(e))
    try:
        obj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=old_key)
        content = obj["Body"].read()
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code in ("404", "NoSuchKey", "NotFound"):
            raise HTTPException(status_code=404, detail="PDF not found")
        raise HTTPException(status_code=500, detail=str(e))
    try:
        r2_client.put_object(Bucket=R2_BUCKET_NAME, Key=new_key, Body=content, ContentType="application/pdf")
        r2_client.delete_object(Bucket=R2_BUCKET_NAME, Key=old_key)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    now_iso = datetime.now(timezone.utc).isoformat()
    folders = set()
    for d in items:
        if isinstance(d, dict) and d.get("name") == old:
            d["name"] = new
            d["file"] = new_key
            if "thumb" in d and d["thumb"]:
                old_thumb = d["thumb"]
                try:
                    obj_t = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=old_thumb)
                    tcontent = obj_t["Body"].read()
                    new_thumb_key = _thumb_key(new)
                    r2_client.put_object(
                        Bucket=R2_BUCKET_NAME,
                        Key=new_thumb_key,
                        Body=tcontent,
                        ContentType="image/jpeg",
                    )
                    d["thumb"] = new_thumb_key
                except Exception:
                    d.pop("thumb", None)
            
            # Do NOT update last_modified here so the PDF retains its original position
            
            if d.get("folder"):
                folders.add(_safe_name(d.get("folder")))
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=index_key,
            Body=json.dumps(items).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    for f in folders or {"root"}:
        scope = f or "root"
        try:
            okey = _order_pdfs_key(scope)
            obj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=okey)
            odata = obj["Body"].read().decode("utf-8")
            oparsed = json.loads(odata)
            if isinstance(oparsed, list):
                new_order = [new if x == old else x for x in oparsed]
                r2_client.put_object(
                    Bucket=R2_BUCKET_NAME,
                    Key=okey,
                    Body=json.dumps(new_order).encode("utf-8"),
                    ContentType="application/json",
                )
        except Exception:
            pass
        invalidate_cache(f"pdfs:order:{scope}")
    return {"ok": True, "old_name": old, "new_name": new}


@router.delete("/pdf/delete")
def delete_pdf(payload: PdfDelete):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    name = _safe_name(payload.name)
    if not name:
        raise HTTPException(status_code=400, detail="PDF name required")
    index_key = _pdf_index_key()
    items = _read(index_key)
    key = f"{R2_BUCKET_NAME}/pdf/{name}.pdf"
    thumb_key = _thumb_key(name)
    try:
        r2_client.delete_object(Bucket=R2_BUCKET_NAME, Key=key)
        try:
            r2_client.delete_object(Bucket=R2_BUCKET_NAME, Key=thumb_key)
        except ClientError:
            pass
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code not in ("404", "NoSuchKey", "NotFound"):
            raise HTTPException(status_code=500, detail=str(e))
    folders = set()
    new_items = []
    for d in items:
        if isinstance(d, dict) and d.get("name") == name:
            if d.get("folder"):
                folders.add(_safe_name(d.get("folder")))
            continue
        new_items.append(d)
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=index_key,
            Body=json.dumps(new_items).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    for f in folders or {"root"}:
        scope = f or "root"
        try:
            okey = _order_pdfs_key(scope)
            obj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=okey)
            data = obj["Body"].read().decode("utf-8")
            parsed = json.loads(data)
            if isinstance(parsed, list):
                new_order = [x for x in parsed if x != name]
                r2_client.put_object(
                    Bucket=R2_BUCKET_NAME,
                    Key=okey,
                    Body=json.dumps(new_order).encode("utf-8"),
                    ContentType="application/json",
                )
        except Exception:
            pass
        invalidate_cache(f"pdfs:order:{scope}")
    return {"ok": True, "name": name}


@router.post("/pdf/move")
def move_pdf(payload: PdfMove):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    name = _safe_name(payload.name)
    if not name:
        raise HTTPException(status_code=400, detail="PDF name required")
    folder = _safe_name(payload.folder) if payload.folder else None
    index_key = _pdf_index_key()
    items = _read(index_key)
    prev_folder = None
    for d in items:
        if isinstance(d, dict) and d.get("name") == name:
            prev_folder = d.get("folder") or None
            if folder:
                d["folder"] = folder
            elif "folder" in d:
                d.pop("folder", None)
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=index_key,
            Body=json.dumps(items).encode("utf-8"),
            ContentType="application/json",
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    try:
        if prev_folder:
            pkey = _order_pdfs_key(prev_folder)
            plist = []
            try:
                pobj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=pkey)
                pdata = pobj["Body"].read().decode("utf-8")
                parsed_p = json.loads(pdata)
                if isinstance(parsed_p, list):
                    plist = parsed_p
            except Exception:
                pass
            if name in plist:
                plist = [x for x in plist if x != name]
                r2_client.put_object(
                    Bucket=R2_BUCKET_NAME,
                    Key=pkey,
                    Body=json.dumps(plist).encode("utf-8"),
                    ContentType="application/json",
                )
        tkey = _order_pdfs_key(folder or "root")
        tlist = []
        try:
            tobj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=tkey)
            tdata = tobj["Body"].read().decode("utf-8")
            parsed_t = json.loads(tdata)
            if isinstance(parsed_t, list):
                tlist = parsed_t
        except Exception:
            pass
        if name not in tlist:
            tlist.append(name)
            r2_client.put_object(
                Bucket=R2_BUCKET_NAME,
                Key=tkey,
                Body=json.dumps(tlist).encode("utf-8"),
                ContentType="application/json",
            )
    except Exception:
        pass
    if prev_folder:
        invalidate_cache(f"pdfs:order:{_safe_name(prev_folder)}")
    invalidate_cache(f"pdfs:order:{_safe_name(folder or 'root')}")
    return {"ok": True, "name": name, "folder": folder or None}


@router.get("/order/pdfs")
def order_pdfs_get(scope: str | None = None):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    safe_scope = _safe_name(scope or "root") or "root"
    cache_key = f"pdfs:order:{safe_scope}"
    cached = get_cached(cache_key, PDF_ORDER_CACHE_TTL)
    if cached is not None:
        return cached
    try:
        obj = r2_client.get_object(Bucket=R2_BUCKET_NAME, Key=_order_pdfs_key(scope))
        data = obj["Body"].read().decode("utf-8")
        arr = json.loads(data)
        if isinstance(arr, list):
            set_cached(cache_key, arr)
            return arr
        return []
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code")
        if code in ("404", "NoSuchKey", "NotFound"):
            return []
        raise HTTPException(status_code=500, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/order/pdfs")
def order_pdfs_set(payload: PdfOrderUpdate):
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    scope = _safe_name(payload.scope or "root") or "root"
    names = [_safe_name(x) for x in (payload.order or []) if _safe_name(x)]
    try:
        r2_client.put_object(
            Bucket=R2_BUCKET_NAME,
            Key=_order_pdfs_key(scope),
            Body=json.dumps(names).encode("utf-8"),
            ContentType="application/json",
        )
        invalidate_cache(f"pdfs:order:{scope}")
        return {"ok": True, "scope": scope, "order": names}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
