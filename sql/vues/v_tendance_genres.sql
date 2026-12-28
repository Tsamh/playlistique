-- Part de chaque genre par mois, comparée au même mois de l'année précédente (en points).
CREATE OR REPLACE VIEW `{projet}.{dataset}.v_tendance_genres` AS
SELECT
  g.mois,
  g.genre,
  g.apparitions,
  g.part_mois,
  p.part_mois AS part_annee_precedente,
  ROUND((g.part_mois - p.part_mois) * 100, 2) AS evolution_points
FROM `{projet}.{dataset}.agg_genres_mois` AS g
LEFT JOIN `{projet}.{dataset}.agg_genres_mois` AS p
  ON p.genre = g.genre
  AND p.mois = DATE_SUB(g.mois, INTERVAL 1 YEAR)
