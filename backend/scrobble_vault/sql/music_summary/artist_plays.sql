SELECT
	s.artist_name,
	COUNT(*)::int AS plays,
	MIN(s.listened_at)::bigint AS first_listened_at
FROM scrobbles s
WHERE ($1::bigint IS NULL OR s.listened_at >= $1)
GROUP BY s.artist_name
ORDER BY plays DESC, s.artist_name ASC;
