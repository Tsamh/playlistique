view: dim_artistes {
  sql_table_name: `@{projet}.@{dataset}.dim_artistes` ;;

  dimension: artist_uri { primary_key: yes hidden: yes sql: ${TABLE}.artist_uri ;; }
  dimension: artiste { sql: ${TABLE}.artiste ;; }
  dimension: genres { label: "Genres Spotify" sql: ${TABLE}.genres ;; }
  dimension: genre_principal { sql: ${TABLE}.genre_principal ;; }
  dimension: pays { map_layer_name: countries sql: ${TABLE}.pays ;; }
  dimension: region { sql: ${TABLE}.region ;; }
  dimension: popularite { type: number sql: ${TABLE}.popularite ;; }
  dimension: abonnes_spotify { type: number sql: ${TABLE}.abonnes_spotify ;; }

  measure: nombre { type: count label: "Artistes" }
  measure: popularite_moyenne { type: average value_format_name: decimal_0 sql: ${popularite} ;; }
}
