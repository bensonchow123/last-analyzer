WITH enriched_scrobbles AS (
	SELECT
		s.listened_at,
		s.artist_name,
		s.track_name,
		t.id AS track_id,
		COALESCE(
			CASE WHEN t.id IS NOT NULL THEN 'track_id:' || t.id::text END,
			'pair:' || LOWER(TRIM(s.artist_name)) || '||' || LOWER(TRIM(s.track_name))
		) AS track_key
	FROM scrobbles s
	LEFT JOIN tracks t
		ON t.id = s.track_id
),
first_seen AS (
	SELECT
		track_key,
		MIN(listened_at)::bigint AS first_listened_at
	FROM enriched_scrobbles
	GROUP BY track_key
),
new_track_keys AS (
	SELECT
		fs.track_key,
		fs.first_listened_at
	FROM first_seen fs
	WHERE ($1::bigint IS NULL OR fs.first_listened_at >= $1)
)
SELECT
	COALESCE(MAX(t_by_id.artist_name), MIN(es.artist_name)) AS artist_name,
	COALESCE(MAX(t_by_id.name), MIN(es.track_name)) AS track_name,
	COUNT(*)::int AS plays,
	nk.first_listened_at,
	COALESCE(MAX(t_by_id.duration), 0)::bigint AS duration_ms,
	MAX(t_by_id.album_title) AS album_name,
	MAX(t_by_id.album_image_extralarge) AS album_image_extralarge,
	MAX(t_by_id.album_image_large) AS album_image_large,
	MAX(t_by_id.album_image_medium) AS album_image_medium,
	MAX(t_by_id.album_image_small) AS album_image_small
FROM enriched_scrobbles es
JOIN new_track_keys nk
	ON nk.track_key = es.track_key
LEFT JOIN tracks t_by_id
	ON t_by_id.id = es.track_id
WHERE ($1::bigint IS NULL OR es.listened_at >= $1)
GROUP BY nk.track_key, nk.first_listened_at
ORDER BY plays DESC, nk.first_listened_at DESC, artist_name ASC, track_name ASC;
