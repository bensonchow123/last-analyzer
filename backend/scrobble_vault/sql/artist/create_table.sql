CREATE TABLE IF NOT EXISTS artists (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    artist_name_norm TEXT NOT NULL,
    mbid TEXT,
    url TEXT,
    tags JSONB,
    embedding VECTOR(384)
);