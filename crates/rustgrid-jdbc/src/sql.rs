//! SQL text built for one JDBC engine: quoting, paging, filters and the grid's DML.
//!
//! The bridge runs whatever text arrives, so every statement the grid issues is written here, in
//! the engine's own dialect (which is why the descriptor carries the quote character and the
//! paging syntax).

use rustgrid_core::{FilterCondition, FilterConjunction, FilterNode, FilterOperator, SortColumn};

use crate::spec::JdbcSpec;

/// ` ORDER BY `a` ASC, `b` DESC`, or empty when the page is unsorted.
pub fn order_clause(spec: &JdbcSpec, order: &[SortColumn]) -> String {
    if order.is_empty() {
        return String::new();
    }
    let columns: Vec<String> = order
        .iter()
        .filter(|column| !column.column.trim().is_empty())
        .map(|column| {
            format!(
                "{} {}",
                spec.quote_identifier(&column.column),
                if column.descending { "DESC" } else { "ASC" }
            )
        })
        .collect();
    if columns.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {}", columns.join(", "))
    }
}

/// ` WHERE …` plus its binds, or empty when nothing enabled is left to filter on.
pub fn filter_clause(spec: &JdbcSpec, filter: &[FilterNode]) -> (String, Vec<Option<String>>) {
    let mut binds = Vec::new();
    match fragment(spec, filter, &mut binds) {
        Some(expression) => (format!(" WHERE {expression}"), binds),
        None => (String::new(), Vec::new()),
    }
}

fn fragment(
    spec: &JdbcSpec,
    filter: &[FilterNode],
    binds: &mut Vec<Option<String>>,
) -> Option<String> {
    let mut clauses: Vec<String> = Vec::new();
    for node in filter {
        let piece = match node {
            FilterNode::Condition(condition) => condition_piece(spec, condition, binds),
            FilterNode::Group(group) => {
                if !group.enabled {
                    None
                } else {
                    fragment(spec, &group.children, binds).map(|inner| format!("({inner})"))
                }
            }
        };
        let Some(piece) = piece else { continue };
        if clauses.is_empty() {
            clauses.push(piece);
        } else {
            let conjunction = match node.conjunction() {
                FilterConjunction::And => "AND",
                FilterConjunction::Or => "OR",
            };
            clauses.push(format!("{conjunction} {piece}"));
        }
    }
    (!clauses.is_empty()).then(|| clauses.join(" "))
}

fn condition_piece(
    spec: &JdbcSpec,
    condition: &FilterCondition,
    binds: &mut Vec<Option<String>>,
) -> Option<String> {
    if !condition.enabled || condition.column.is_empty() {
        return None;
    }
    let operator = condition.operator;
    if operator.needs_value() && condition.value.is_empty() {
        return None;
    }
    if operator.needs_second_value() && condition.value2.is_empty() {
        return None;
    }

    let column = spec.quote_identifier(&condition.column);
    let value = condition.value.as_str();
    let piece = match operator {
        FilterOperator::Equal => push(binds, value, format!("{column} = ?")),
        FilterOperator::NotEqual => push(binds, value, format!("{column} <> ?")),
        FilterOperator::LessThan => push(binds, value, format!("{column} < ?")),
        FilterOperator::LessOrEqual => push(binds, value, format!("{column} <= ?")),
        FilterOperator::GreaterThan => push(binds, value, format!("{column} > ?")),
        FilterOperator::GreaterOrEqual => push(binds, value, format!("{column} >= ?")),
        // The value is literal text the user typed, so `%` and `_` inside it must not act as
        // wildcards: both are escaped and the clause declares the escape character.
        FilterOperator::Contains => like(binds, &column, value, true, true, false),
        FilterOperator::NotContains => like(binds, &column, value, true, true, true),
        FilterOperator::StartsWith => like(binds, &column, value, false, true, false),
        FilterOperator::NotStartsWith => like(binds, &column, value, false, true, true),
        FilterOperator::EndsWith => like(binds, &column, value, true, false, false),
        FilterOperator::NotEndsWith => like(binds, &column, value, true, false, true),
        FilterOperator::IsNull => format!("{column} IS NULL"),
        FilterOperator::IsNotNull => format!("{column} IS NOT NULL"),
        FilterOperator::IsEmpty => format!("({column} IS NULL OR {column} = '')"),
        FilterOperator::IsNotEmpty => format!("({column} IS NOT NULL AND {column} <> '')"),
        FilterOperator::Between => {
            binds.push(Some(condition.value.clone()));
            binds.push(Some(condition.value2.clone()));
            format!("{column} BETWEEN ? AND ?")
        }
        FilterOperator::NotBetween => {
            binds.push(Some(condition.value.clone()));
            binds.push(Some(condition.value2.clone()));
            format!("{column} NOT BETWEEN ? AND ?")
        }
        FilterOperator::InList | FilterOperator::NotInList => {
            let values = condition.list_values();
            if values.is_empty() {
                return None;
            }
            let placeholders = vec!["?"; values.len()].join(", ");
            for value in values {
                binds.push(Some(value));
            }
            let negation = if operator == FilterOperator::NotInList {
                "NOT "
            } else {
                ""
            };
            format!("{column} {negation}IN ({placeholders})")
        }
    };
    Some(piece)
}

/// A `LIKE` condition. `leading`/`trailing` open that side of the pattern with `%`; the user's own
/// wildcards are escaped so the filter matches what was typed.
fn like(
    binds: &mut Vec<Option<String>>,
    column: &str,
    value: &str,
    leading: bool,
    trailing: bool,
    negate: bool,
) -> String {
    let mut escaped = String::with_capacity(value.len() + 2);
    if leading {
        escaped.push('%');
    }
    for ch in value.chars() {
        if ch == '\\' || ch == '%' || ch == '_' {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    if trailing {
        escaped.push('%');
    }
    binds.push(Some(escaped));
    let negation = if negate { "NOT " } else { "" };
    format!("{column} {negation}LIKE ? ESCAPE '\\'")
}

fn push(binds: &mut Vec<Option<String>>, value: &str, sql: String) -> String {
    binds.push(Some(value.to_string()));
    sql
}

/// `SELECT COUNT(*) …`, for the grid's record status.
pub fn count_sql(
    spec: &JdbcSpec,
    database: &str,
    table: &str,
    filter: &[FilterNode],
) -> (String, Vec<Option<String>>) {
    let (where_sql, binds) = filter_clause(spec, filter);
    (
        format!(
            "SELECT COUNT(*) FROM {}{where_sql}",
            spec.table_ref(database, table)
        ),
        binds,
    )
}

/// `INSERT INTO … (columns) VALUES (?, …)` for one row.
pub fn insert_sql(
    spec: &JdbcSpec,
    database: &str,
    table: &str,
    values: &[(String, Option<String>)],
) -> (String, Vec<Option<String>>) {
    let columns: Vec<String> = values
        .iter()
        .map(|(column, _)| spec.quote_identifier(column))
        .collect();
    let placeholders = vec!["?"; values.len()].join(", ");
    let binds = values.iter().map(|(_, value)| value.clone()).collect();
    (
        format!(
            "INSERT INTO {} ({}) VALUES ({placeholders})",
            spec.table_ref(database, table),
            columns.join(", ")
        ),
        binds,
    )
}

/// `UPDATE … SET … WHERE <key>`, with `NULL` keys written as `IS NULL`.
pub fn update_sql(
    spec: &JdbcSpec,
    database: &str,
    table: &str,
    set: &[(String, Option<String>)],
    keys: &[(String, Option<String>)],
) -> (String, Vec<Option<String>>) {
    let mut binds: Vec<Option<String>> = Vec::new();
    let assignments: Vec<String> = set
        .iter()
        .map(|(column, value)| {
            binds.push(value.clone());
            format!("{} = ?", spec.quote_identifier(column))
        })
        .collect();
    let where_sql = key_predicate(spec, keys, &mut binds);
    (
        format!(
            "UPDATE {} SET {} WHERE {where_sql}",
            spec.table_ref(database, table),
            assignments.join(", ")
        ),
        binds,
    )
}

/// `DELETE FROM … WHERE <key>`.
pub fn delete_sql(
    spec: &JdbcSpec,
    database: &str,
    table: &str,
    keys: &[(String, Option<String>)],
) -> (String, Vec<Option<String>>) {
    let mut binds: Vec<Option<String>> = Vec::new();
    let where_sql = key_predicate(spec, keys, &mut binds);
    (
        format!(
            "DELETE FROM {} WHERE {where_sql}",
            spec.table_ref(database, table)
        ),
        binds,
    )
}

fn key_predicate(
    spec: &JdbcSpec,
    keys: &[(String, Option<String>)],
    binds: &mut Vec<Option<String>>,
) -> String {
    if keys.is_empty() {
        // The grid never stages an edit without a key, so this only guards a hand-built call.
        return "1 = 0".to_string();
    }
    keys.iter()
        .map(|(column, value)| {
            let column = spec.quote_identifier(column);
            match value {
                Some(value) => {
                    binds.push(Some(value.clone()));
                    format!("{column} = ?")
                }
                None => format!("{column} IS NULL"),
            }
        })
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// One page of a table: the grid's statement, paging in the engine's syntax.
pub fn page_sql(
    spec: &JdbcSpec,
    database: &str,
    table: &str,
    offset: u64,
    limit: u64,
    order_by: &[SortColumn],
    filter: &[FilterNode],
) -> (String, Vec<Option<String>>) {
    let (where_sql, binds) = filter_clause(spec, filter);
    let order_sql = order_clause(spec, order_by);
    (
        format!(
            "SELECT * FROM {}{where_sql}{order_sql} {}",
            spec.table_ref(database, table),
            spec.paging.clause(offset, limit)
        ),
        binds,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustgrid_core::{FilterGroup, FilterOperator};

    fn hive() -> JdbcSpec {
        toml::from_str(
            "id=\"hive\"\nname=\"Hive\"\nurl=\"jdbc:hive2://{host}:{port}/{database}\"\n\
             class=\"X\"\nport=10000\npaging=\"limit_offset_comma\"\n",
        )
        .expect("descriptor")
    }

    fn condition(column: &str, operator: FilterOperator, value: &str) -> FilterNode {
        let mut condition = FilterCondition::new(column);
        condition.operator = operator;
        condition.value = value.to_string();
        FilterNode::Condition(condition)
    }

    #[test]
    fn a_page_pages_the_hive_way() {
        let (sql, binds) = page_sql(&hive(), "default", "events", 100, 50, &[], &[]);
        assert_eq!(sql, "SELECT * FROM `default`.`events` LIMIT 100,50");
        assert!(binds.is_empty());
    }

    #[test]
    fn a_filter_and_sort_keep_their_bind_order() {
        let filter = vec![
            condition("region", FilterOperator::Equal, "cn"),
            condition("id", FilterOperator::GreaterOrEqual, "10"),
        ];
        let order = vec![SortColumn {
            column: "id".to_string(),
            descending: true,
        }];
        let (sql, binds) = page_sql(&hive(), "default", "events", 0, 20, &order, &filter);
        assert_eq!(
            sql,
            "SELECT * FROM `default`.`events` WHERE `region` = ? AND `id` >= ? ORDER BY `id` \
             DESC LIMIT 0,20"
        );
        assert_eq!(binds, vec![Some("cn".to_string()), Some("10".to_string())]);
    }

    #[test]
    fn a_group_is_parenthesized_and_disabled_nodes_are_skipped() {
        let group = FilterGroup {
            children: vec![condition("id", FilterOperator::Equal, "1")],
            conjunction: FilterConjunction::Or,
            enabled: true,
        };
        let mut off = FilterCondition::new("name");
        off.value = "x".to_string();
        off.enabled = false;
        let (sql, _) = filter_clause(
            &hive(),
            &[FilterNode::Group(group), FilterNode::Condition(off)],
        );
        assert_eq!(sql, " WHERE (`id` = ?)");
    }

    #[test]
    fn a_like_filter_escapes_the_users_own_wildcards() {
        // Searching for "100%" must match the literal text, not "starts with 100".
        let (sql, binds) = filter_clause(
            &hive(),
            &[condition("note", FilterOperator::Contains, "100%")],
        );
        assert!(sql.contains("LIKE ? ESCAPE '\\'"), "{sql}");
        assert_eq!(binds, vec![Some("%100\\%%".to_string())]);
    }

    #[test]
    fn prefix_and_suffix_matches_open_the_right_side() {
        let (_, binds) = filter_clause(
            &hive(),
            &[condition("name", FilterOperator::StartsWith, "ab")],
        );
        assert_eq!(binds, vec![Some("ab%".to_string())]);
        let (_, binds) = filter_clause(
            &hive(),
            &[condition("name", FilterOperator::EndsWith, "ab")],
        );
        assert_eq!(binds, vec![Some("%ab".to_string())]);
    }

    #[test]
    fn a_null_key_is_matched_with_is_null() {
        let (sql, binds) = delete_sql(
            &hive(),
            "default",
            "events",
            &[
                ("id".to_string(), Some("7".to_string())),
                ("tenant".to_string(), None),
            ],
        );
        assert_eq!(
            sql,
            "DELETE FROM `default`.`events` WHERE `id` = ? AND `tenant` IS NULL"
        );
        assert_eq!(binds, vec![Some("7".to_string())]);
    }
}
