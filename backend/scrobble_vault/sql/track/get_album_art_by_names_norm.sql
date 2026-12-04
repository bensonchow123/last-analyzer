SELECT album_image_extralarge, album_image_large, album_image_medium, album_image_small
FROM tracks
WHERE artist_name_norm = $1 AND track_name_norm = $2;