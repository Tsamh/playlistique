-- Poids de chaque type de playlist selon le mois de l'année (saisonnalité : Noël, été, sport en janvier).
CREATE OR REPLACE VIEW `{projet}.{dataset}.v_saisonnalite_types` AS
SELECT
  mois_annee,
  type_playlist,
  playlists,
  ROUND(playlists / SUM(playlists) OVER (PARTITION BY mois_annee), 4) AS part_mois_annee
FROM (
  SELECT EXTRACT(MONTH FROM mois) AS mois_annee, type_playlist, SUM(playlists) AS playlists
  FROM `{projet}.{dataset}.agg_types_playlist_mois`
  GROUP BY mois_annee, type_playlist
) AS par_mois
