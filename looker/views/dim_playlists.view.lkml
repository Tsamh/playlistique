view: dim_playlists {
  sql_table_name: `@{projet}.@{dataset}.dim_playlists` ;;

  dimension: pid { primary_key: yes type: number sql: ${TABLE}.pid ;; }
  dimension: nom { sql: ${TABLE}.nom ;; }
  dimension: nom_normalise { hidden: yes sql: ${TABLE}.nom_normalise ;; }
  dimension: type_playlist { label: "Type de playlist" sql: ${TABLE}.type_playlist ;; }
  dimension: collaborative { type: yesno sql: ${TABLE}.collaborative ;; }
  dimension_group: modification {
    type: time
    timeframes: [date, month, year]
    sql: ${TABLE}.date_modification ;;
  }
  dimension: abonnes { type: number sql: ${TABLE}.abonnes ;; }
  dimension: nb_pistes { type: number sql: ${TABLE}.nb_pistes ;; }
  dimension: taille {
    type: tier
    tiers: [10, 25, 50, 100]
    style: integer
    sql: ${nb_pistes} ;;
  }

  measure: nombre { type: count label: "Playlists" }
  measure: abonnes_total { type: sum sql: ${abonnes} ;; }
  measure: pistes_moyennes { type: average value_format_name: decimal_1 sql: ${nb_pistes} ;; }
  measure: duree_moyenne_min { type: average value_format_name: decimal_1 sql: ${TABLE}.duree_min ;; }
  measure: part_collaboratives { type: average value_format_name: percent_1 sql: CASE WHEN ${collaborative} THEN 1 ELSE 0 END ;; }
}
