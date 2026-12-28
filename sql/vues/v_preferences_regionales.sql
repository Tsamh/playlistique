-- Genres préférés selon la région d'origine des artistes, avec leur rang dans la région.
CREATE OR REPLACE VIEW `{projet}.{dataset}.v_preferences_regionales` AS
SELECT
  region,
  genre,
  apparitions,
  artistes,
  part_region,
  RANK() OVER (PARTITION BY region ORDER BY apparitions DESC, genre) AS rang_region
FROM `{projet}.{dataset}.agg_genres_region`
WHERE region NOT IN ('Inconnue', 'Autre')
