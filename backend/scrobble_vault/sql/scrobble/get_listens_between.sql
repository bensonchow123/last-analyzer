SELECT listened_at, artist_name, track_name
FROM scrobbles
WHERE listened_at BETWEEN $1 AND $2;