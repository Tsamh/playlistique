view: v_preferences_regionales {
  sql_table_name: `@{projet}.@{dataset}.v_preferences_regionales` ;;

  dimension: region { sql: ${TABLE}.region ;; }
  dimension: genre { sql: ${TABLE}.genre ;; }
  dimension: rang_region { type: number sql: ${TABLE}.rang_region ;; }

  measure: apparitions { type: sum sql: ${TABLE}.apparitions ;; }
  measure: artistes { type: sum sql: ${TABLE}.artistes ;; }
  measure: part_region { type: average value_format_name: percent_1 sql: ${TABLE}.part_region ;; }
}
