# Flashcard storage

The app uses PostgreSQL for cards, decks and review history. Configure DATABASE_URL
in the server environment. NEON_DATABASE_URL and NEON_URL take precedence if set.
Keep the existing R2 settings for audio and story JSON.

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

## Reviews

Each browser stores a random learner ID in local storage. Clearing site data or
changing browsers starts a separate history. The ID is not a sign-in system.
Progress is shared across exact German and English pairs within that profile.
The daily review screen prioritizes overdue cards and then shows unseen pairs.
Deck-specific practice is independent of scheduled reviews.

Tap to reveal the answer. Swipe right for correct. Swipe left
after revealing a missed word to reset its streak and retry in ten minutes.
The base intervals are 1, 3, 7, 14, 30, 60, 120 and 180 days. Up to 3 seconds
uses the full interval, up to 10 seconds uses half, and up to 30 seconds uses
a quarter. Longer recalls retry in an hour without advancing and move learned
words back to learning. Five advances mark a word learned.
