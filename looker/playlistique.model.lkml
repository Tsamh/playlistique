connection: "bigquery_playlistique"

include: "/views/*.view.lkml"
include: "/dashboards/*.dashboard.lookml"

datagroup: chargement_hebdomadaire {
  sql_trigger: SELECT MAX(mois) FROM `@{projet}.@{dataset}.dim_playlists` ;;
  max_cache_age: "168 hours"
}

persist_with: chargement_hebdomadaire

explore: pistes {
  label: "Pistes des playlists"
  from: fait_pistes_playlists
  view_name: pistes
  description: "Une ligne par morceau d'une playlist : à filtrer par période, région, genre ou type de playlist"
  always_filter: {
    filters: [pistes.mois_month: "36 months"]
  }
  join: playlists {
    from: dim_playlists
    type: left_outer
    relationship: many_to_one
    sql_on: ${pistes.pid} = ${playlists.pid} ;;
  }
  join: artistes {
    from: dim_artistes
    type: left_outer
    relationship: many_to_one
    sql_on: ${pistes.artist_uri} = ${artistes.artist_uri} ;;
  }
}

explore: tendance_genres {
  label: "Tendance des genres"
  from: v_tendance_genres
}

explore: top_artistes {
  label: "Artistes de l'année"
  from: v_top_artistes_annee
}

explore: preferences_regionales {
  label: "Préférences régionales"
  from: v_preferences_regionales
}

explore: saisonnalite {
  label: "Saisonnalité des playlists"
  from: v_saisonnalite_types
}

explore: qualite {
  label: "Qualité du nettoyage"
  from: qualite_nettoyage
}
