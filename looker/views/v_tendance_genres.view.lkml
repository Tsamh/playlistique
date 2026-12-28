view: v_tendance_genres {
  sql_table_name: `@{projet}.@{dataset}.v_tendance_genres` ;;

  dimension_group: mois { type: time timeframes: [month, year] datatype: date convert_tz: no sql: ${TABLE}.mois ;; }
  dimension: genre { sql: ${TABLE}.genre ;; }
  dimension: evolution_points { type: number sql: ${TABLE}.evolution_points ;; }

  measure: apparitions { type: sum sql: ${TABLE}.apparitions ;; }
  measure: part_mois { type: average value_format_name: percent_1 sql: ${TABLE}.part_mois ;; }
  measure: part_annee_precedente { type: average value_format_name: percent_1 sql: ${TABLE}.part_annee_precedente ;; }
  measure: evolution_moyenne_points { type: average value_format_name: decimal_2 sql: ${TABLE}.evolution_points ;; }
}
