view: fait_pistes_playlists {
  sql_table_name: `@{projet}.@{dataset}.fait_pistes_playlists` ;;

  dimension: cle {
    primary_key: yes
    hidden: yes
    sql: CONCAT(CAST(${TABLE}.pid AS STRING), '-', ${TABLE}.track_uri) ;;
  }
  dimension: pid { type: number hidden: yes sql: ${TABLE}.pid ;; }
  dimension_group: mois {
    type: time
    timeframes: [month, quarter, year, month_name]
    datatype: date
    convert_tz: no
    sql: ${TABLE}.mois ;;
  }
  dimension: type_playlist { label: "Type de playlist" sql: ${TABLE}.type_playlist ;; }
  dimension: position { type: number sql: ${TABLE}.position ;; }
  dimension: track_uri { hidden: yes sql: ${TABLE}.track_uri ;; }
  dimension: morceau {
    sql: ${TABLE}.morceau ;;
    link: { label: "Écouter sur Spotify" url: "https://open.spotify.com/track/{{ track_uri._value | remove: 'spotify:track:' }}" }
  }
  dimension: artist_uri { hidden: yes sql: ${TABLE}.artist_uri ;; }
  dimension: artiste { sql: ${TABLE}.artiste ;; }
  dimension: album { sql: ${TABLE}.album ;; }
  dimension: genre { label: "Genre" sql: ${TABLE}.genre_principal ;; }
  dimension: pays { map_layer_name: countries sql: ${TABLE}.pays ;; }
  dimension: region { label: "Région de l'artiste" sql: ${TABLE}.region ;; }
  dimension: duree_min { type: number value_format_name: decimal_1 sql: ${TABLE}.duree_ms / 60000 ;; }

  measure: apparitions { type: count label: "Apparitions" }
  measure: playlists { type: count_distinct sql: ${pid} ;; }
  measure: morceaux { type: count_distinct sql: ${track_uri} ;; }
  measure: artistes { type: count_distinct sql: ${artist_uri} ;; }
  measure: duree_moyenne_min { type: average value_format_name: decimal_1 sql: ${duree_min} ;; }
}
