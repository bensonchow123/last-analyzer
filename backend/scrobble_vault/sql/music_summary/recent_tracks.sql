SELECT
	s.listened_at,
	s.artist_name,
	s.track_name,
	s.album_name,
	COALESCE(t.duration, 0)::bigint AS duration_ms,
	MAX(t.album_image_extralarge) AS album_image_extralarge,
	MAX(t.album_image_large) AS album_image_large,
	MAX(t.album_image_medium) AS album_image_medium,
	MAX(t.album_image_small) AS album_image_small
FROM scrobbles s
LEFT JOIN tracks t
	ON t.id = s.track_id
WHERE ($1::bigint IS NULL OR s.listened_at >= $1)
GROUP BY s.listened_at, s.artist_name, s.track_name, s.album_name, t.duration
ORDER BY s.listened_at DESC
LIMIT 15;
