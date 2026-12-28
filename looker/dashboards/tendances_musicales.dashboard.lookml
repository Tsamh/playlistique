- dashboard: tendances_musicales
  title: "Tendances musicales des playlists"
  layout: newspaper
  preferred_viewer: dashboards-next
  description: "Genres en vogue, artistes les plus présents, préférences régionales et saisonnalité des playlists"
  refresh: 1 day

  filters:
  - name: periode
    title: "Période"
    type: field_filter
    default_value: "36 months"
    model: playlistique
    explore: pistes
    field: pistes.mois_month
  - name: region
    title: "Région de l'artiste"
    type: field_filter
    model: playlistique
    explore: pistes
    field: pistes.region
  - name: type_playlist
    title: "Type de playlist"
    type: field_filter
    model: playlistique
    explore: pistes
    field: pistes.type_playlist

  elements:
  - name: kpi_playlists
    title: "Playlists"
    model: playlistique
    explore: pistes
    type: single_value
    fields: [pistes.playlists]
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 0
    col: 0
    width: 6
    height: 3
  - name: kpi_morceaux
    title: "Morceaux différents"
    model: playlistique
    explore: pistes
    type: single_value
    fields: [pistes.morceaux]
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 0
    col: 6
    width: 6
    height: 3
  - name: kpi_artistes
    title: "Artistes"
    model: playlistique
    explore: pistes
    type: single_value
    fields: [pistes.artistes]
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 0
    col: 12
    width: 6
    height: 3
  - name: kpi_duree
    title: "Durée moyenne d'un morceau (min)"
    model: playlistique
    explore: pistes
    type: single_value
    fields: [pistes.duree_moyenne_min]
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 0
    col: 18
    width: 6
    height: 3

  - name: genres_dans_le_temps
    title: "Part des genres au fil des mois"
    model: playlistique
    explore: pistes
    type: looker_area
    fields: [pistes.mois_month, pistes.genre, pistes.apparitions]
    pivots: [pistes.genre]
    sorts: [pistes.mois_month]
    stacking: percent
    show_null_points: false
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 3
    col: 0
    width: 16
    height: 8
  - name: evolution_genres
    title: "Évolution sur un an (points de part)"
    model: playlistique
    explore: tendance_genres
    type: looker_bar
    fields: [tendance_genres.genre, tendance_genres.evolution_moyenne_points]
    filters: {tendance_genres.mois_month: "12 months"}
    sorts: [tendance_genres.evolution_moyenne_points desc]
    row: 3
    col: 16
    width: 8
    height: 8

  - name: top_artistes
    title: "Artistes les plus présents"
    model: playlistique
    explore: pistes
    type: looker_bar
    fields: [pistes.artiste, pistes.genre, pistes.apparitions, pistes.playlists]
    sorts: [pistes.apparitions desc]
    limit: 15
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 11
    col: 0
    width: 12
    height: 8
  - name: morceaux_en_vogue
    title: "Morceaux en vogue"
    model: playlistique
    explore: pistes
    type: looker_grid
    fields: [pistes.morceau, pistes.artiste, pistes.genre, pistes.apparitions]
    sorts: [pistes.apparitions desc]
    limit: 20
    listen: {periode: pistes.mois_month, region: pistes.region, type_playlist: pistes.type_playlist}
    row: 11
    col: 12
    width: 12
    height: 8

  - name: preferences_regionales
    title: "Genres par région d'origine des artistes"
    model: playlistique
    explore: preferences_regionales
    type: looker_grid
    fields: [preferences_regionales.region, preferences_regionales.genre, preferences_regionales.part_region]
    pivots: [preferences_regionales.region]
    sorts: [preferences_regionales.genre]
    series_cell_visualizations: {preferences_regionales.part_region: {is_active: true}}
    row: 19
    col: 0
    width: 12
    height: 8
  - name: saisonnalite
    title: "Saisonnalité des types de playlist"
    model: playlistique
    explore: saisonnalite
    type: looker_line
    fields: [saisonnalite.mois_annee, saisonnalite.type_playlist, saisonnalite.part_mois_annee]
    pivots: [saisonnalite.type_playlist]
    sorts: [saisonnalite.mois_annee]
    row: 19
    col: 12
    width: 12
    height: 8

  - name: types_de_playlist
    title: "Types de playlist : taille et abonnés"
    model: playlistique
    explore: pistes
    type: looker_column
    fields: [playlists.type_playlist, playlists.nombre, playlists.pistes_moyennes]
    sorts: [playlists.nombre desc]
    listen: {periode: pistes.mois_month, region: pistes.region}
    row: 27
    col: 0
    width: 16
    height: 7
  - name: qualite
    title: "Qualité du dernier nettoyage"
    model: playlistique
    explore: qualite
    type: looker_grid
    fields: [qualite.indicateur, qualite.valeur]
    row: 27
    col: 16
    width: 8
    height: 7
