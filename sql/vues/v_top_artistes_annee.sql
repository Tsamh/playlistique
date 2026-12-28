-- Les 20 artistes les plus présents dans les playlists chaque année.
CREATE OR REPLACE VIEW `{projet}.{dataset}.v_top_artistes_annee` AS
SELECT annee, artiste, genre_principal, apparitions, playlists, rang
FROM (
  SELECT
    EXTRACT(YEAR FROM mois) AS annee,
    artiste,
    genre_principal,
    SUM(apparitions) AS apparitions,
    SUM(playlists) AS playlists,
    RANK() OVER (PARTITION BY EXTRACT(YEAR FROM mois) ORDER BY SUM(apparitions) DESC, artiste) AS rang
  FROM `{projet}.{dataset}.agg_artistes_mois`
  GROUP BY annee, artiste, genre_principal
) AS classement
WHERE rang <= 20
