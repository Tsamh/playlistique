view: v_saisonnalite_types {
  sql_table_name: `@{projet}.@{dataset}.v_saisonnalite_types` ;;

  dimension: mois_annee { type: number label: "Mois de l'année" sql: ${TABLE}.mois_annee ;; }
  dimension: type_playlist { label: "Type de playlist" sql: ${TABLE}.type_playlist ;; }

  measure: playlists { type: sum sql: ${TABLE}.playlists ;; }
  measure: part_mois_annee { type: average value_format_name: percent_1 sql: ${TABLE}.part_mois_annee ;; }
}
