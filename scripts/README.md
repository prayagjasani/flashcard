# Flashcard storage

The app uses PostgreSQL for cards, decks and review history. Configure DATABASE_URL
in the server environment. NEON_DATABASE_URL and NEON_URL take precedence if set.
Keep the existing R2 settings for audio and story JSON.

Run `python -m scripts.import_examples` after importing vocabulary or before
upgrading an existing SQL installation. This creates fc_examples and copies
matching bilingual examples from R2 without replacing saved rows. Generating
missing lines uses GEMINI_API_KEY and saves the result in SQL. The review screen
does this in advance, up to 20 lines per request, when any of the next 10 cards
has no line. A card also has a Create line button if that fails.
Matching words of a line and its translation are stored in fc_line_pairs, which
is created when first needed, and shown in the same color after a flip.

## Importing into a fresh database

Pause edits in the old app during the import and switch all instances together.
Run these commands from the repository root with requirements.txt installed.

    python -m scripts.migrate_csv
    python -m scripts.migrate_csv --apply
    python -m scripts.migrate_csv --verify

The first command validates the R2 files. The second creates tables, refuses
to overwrite populated tables, compares every record before commit and checks
the committed data again. The last command compares against R2 independently.
Run it before editing SQL decks. Later edits will naturally differ from R2.

The original R2 CSVs and folder metadata are a point-in-time backup. New edits
go only to SQL. Back up PostgreSQL before restoring or switching databases.
The imported folder table preserves historical assignments for recovery.
The app has no flashcard folder management routes.

## Books

Books are in beta. The screen is at /books and has no navigation button.
Books are PDF files of up to 50 MB in R2. Adding the first book creates the
tables fc_books, fc_book_pages and fc_book_words. Only the open page and the one
after it are prepared, using GEMINI_API_KEY; scanned pages are transcribed first.
The text of each prepared page is sent to Gemini. A page opens for reading once
every word was answered correctly. Studied words join a Book_ deck and the daily
review with their sentence from the book. Deleting a book keeps those words.

## Reviews

All devices use the same personal review schedule. The server ignores old
browser IDs. Until the first shared review of an exact German and English
pair, the highest existing stage wins, with ties going to the later due date.
The original records stay in PostgreSQL. Reopening the app or returning to
its tab refreshes progress. Anyone who can reach the app can change this
shared progress. There is no sign-in.
The daily review screen prioritizes overdue cards and then shows unseen pairs.
Deck-specific practice is independent of scheduled reviews.

Tap to reveal the answer. Swipe right for correct. Swipe left
after revealing a missed word to reset its streak and retry in ten minutes.
The base intervals are 1, 3, 7, 14, 30, 60, 120 and 180 days. Up to 6 seconds
uses the full interval, up to 10 seconds uses half, and up to 30 seconds uses
a quarter. Longer recalls also use a quarter of the current step but do not
advance; new words retry in an hour. Progress only drops after a miss.
Five advances mark a word learned.

Reviews include words and phrases of up to five words. Full sentences and
grammar exercises are skipped, and the library shows how many. Correcting a
card keeps its progress; replacing it with a different word starts a new one.
