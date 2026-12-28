view: v_top_artistes_annee {
  sql_table_name: `@{projet}.@{dataset}.v_top_artistes_annee` ;;

  dimension: annee { type: number value_format_name: id sql: ${TABLE}.annee ;; }
  dimension: rang { type: number sql: ${TABLE}.rang ;; }
  dimension: artiste { sql: ${TABLE}.artiste ;; }
  dimension: genre_principal { sql: ${TABLE}.genre_principal ;; }

  measure: apparitions { type: sum sql: ${TABLE}.apparitions ;; }
  measure: playlists { type: sum sql: ${TABLE}.playlists ;; }
}
