view: qualite_nettoyage {
  sql_table_name: `@{projet}.@{dataset}.qualite_nettoyage` ;;

  dimension: indicateur { primary_key: yes sql: ${TABLE}.indicateur ;; }
  measure: valeur { type: sum sql: ${TABLE}.valeur ;; }
}
