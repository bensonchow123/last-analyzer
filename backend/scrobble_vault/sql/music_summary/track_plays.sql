SELECT
	s.artist_name,
	s.track_name,
	COUNT(*)::int AS plays,
	MIN(s.listened_at)::bigint AS first_listened_at,
	COALESCE(MAX(t.duration), 0)::bigint AS duration_ms,
	MAX(t.album_title) AS album_name,
	MAX(t.album_image_extralarge) AS album_image_extralarge,
	MAX(t.album_image_large) AS album_image_large,
	MAX(t.album_image_medium) AS album_image_medium,
	MAX(t.album_image_small) AS album_image_small
FROM scrobbles s
LEFT JOIN tracks t
	ON t.id = s.track_id
WHERE ($1::bigint IS NULL OR s.listened_at >= $1)
GROUP BY s.artist_name, s.track_name
ORDER BY plays DESC, s.artist_name ASC, s.track_name ASC;
