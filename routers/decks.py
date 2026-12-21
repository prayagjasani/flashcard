import io
import asyncio
from fastapi import APIRouter, HTTPException
from gtts import gTTS
from botocore.exceptions import ClientError
from models import DeckCreate, DeckUpdate, DeckDelete, DeckRename
from services.storage import r2_client, R2_BUCKET_NAME
from services.audio import _safe_tts_key_helper as _safe_tts_key
from services.executor import get_executor
from services import postgres_store as db
from utils import safe_deck_name as _safe_deck_name

router = APIRouter()


@router.get("/decks")
def list_decks():
    return db.list_decks()


@router.get("/home-data")
def get_home_data():
    return {'decks': db.list_decks(), 'folders': [], 'folder_order': []}


@router.get("/cards")
def get_cards(deck: str = "list"):
    return db.get_cards(deck)


@router.get("/deck/csv")
def get_deck_csv(deck: str):
    return db.export_csv(deck)


@router.post("/deck/create")
def create_deck(payload: DeckCreate):
    return db.deck_change('create', payload)


@router.post("/deck/update")
def update_deck(payload: DeckUpdate):
    return db.deck_change('update', payload)


@router.delete("/deck/delete")
def delete_deck(payload: DeckDelete):
    return db.deck_change('delete', payload)


@router.post("/deck/rename")
def rename_deck(payload: DeckRename):
    return db.deck_change('rename', payload)


@router.get("/preload_deck_audio")
async def preload_deck_audio(deck: str, lang: str = "de"):
    """Preload all audio files for a deck and return URLs with concurrent processing."""
    if not r2_client or not R2_BUCKET_NAME:
        raise HTTPException(status_code=400, detail="Cloudflare R2 is not configured")
    
    # Get deck data
    safe = _safe_deck_name(deck)
    if not safe:
        raise HTTPException(status_code=400, detail="Invalid deck name")
    
    cards = await asyncio.to_thread(db.get_cards, safe)
    try:
        # Process all audio files concurrently
        async def process_audio_file(card):
            """Process a single audio file asynchronously."""
            text = card["de"]
            key = _safe_tts_key(text, lang)
            
            def check_and_generate():
                try:
                    # Check if exists
                    r2_client.head_object(Bucket=R2_BUCKET_NAME, Key=key)
                    return text, f"/r2/get?key={key}"
                except ClientError:
                    # Generate and upload if not exists
                    try:
                        buf = io.BytesIO()
                        gTTS(text=text, lang=lang).write_to_fp(buf)
                        buf.seek(0)
                        r2_client.put_object(
                            Bucket=R2_BUCKET_NAME,
                            Key=key,
                            Body=buf.getvalue(),
                            ContentType="audio/mpeg",
                        )
                        return text, f"/r2/get?key={key}"
                    except Exception:
                        # Skip this audio if generation fails
                        return None, None
            
            # Run the blocking operation in a thread pool
            executor = get_executor()
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(executor, check_and_generate)
            return result
        
        # Process all cards concurrently (limit to 10 concurrent operations)
        semaphore = asyncio.Semaphore(10)
        
        async def process_with_semaphore(card):
            async with semaphore:
                return await process_audio_file(card)
        
        # Execute all tasks concurrently
        tasks = [process_with_semaphore(card) for card in cards]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Build audio_urls from results
        audio_urls = {}
        for result in results:
            if isinstance(result, Exception):
                continue  # Skip failed operations
            text, url = result
            if text and url:
                audio_urls[text] = url
        
        return {"audio_urls": audio_urls}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Failed to preload deck audio: {str(e)}")
