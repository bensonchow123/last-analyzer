SELECT
	EXTRACT(HOUR FROM to_timestamp(s.listened_at))::int AS hour,
	COUNT(*)::int AS scrobbles,
	COALESCE(SUM(t.duration), 0)::bigint AS duration_ms
FROM scrobbles s
LEFT JOIN tracks t
	ON t.id = s.track_id
WHERE ($1::bigint IS NULL OR s.listened_at >= $1)
GROUP BY hour
ORDER BY hour ASC;
