INSERT INTO artists (
    name, artist_name_norm, mbid, url,
    tags,
    embedding
) VALUES (
    $1, $2, $3, $4,
    $5,
    $6
)
ON CONFLICT (artist_name_norm) DO NOTHING;