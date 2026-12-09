//! Resumable staged table rewrite for exclusive column changes.

use anyhow::{Context, Result, anyhow};
use decentdb::{Db, Value};

const STATE_TABLE: &str = "__decentdb_staged_rewrites";

pub fn rewrite_drop_column(
    db: &Db,
    table_name: &str,
    column_name: &str,
    chunk_rows: usize,
    progress: &mut dyn FnMut(&str, i64, i64),
) -> Result<()> {
    if chunk_rows == 0 {
        return Err(anyhow!("chunk size must be greater than zero"));
    }
    db.execute(&format!(
        "CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
            table_name TEXT PRIMARY KEY,
            column_name TEXT NOT NULL,
            shadow_name TEXT NOT NULL,
            last_pk INT64 NOT NULL,
            baseline_rows INT64 NOT NULL,
            phase TEXT NOT NULL
        )"
    ))?;
    let snapshot = db.get_schema_snapshot()?;
    let table = snapshot
        .tables
        .iter()
        .find(|table| table.name.eq_ignore_ascii_case(table_name))
        .ok_or_else(|| anyhow!("unknown table `{table_name}`"))?;
    if table
        .columns
        .iter()
        .all(|column| !column.name.eq_ignore_ascii_case(column_name))
    {
        return Err(anyhow!(
            "unknown column `{column_name}` on `{}`",
            table.name
        ));
    }
    if table.primary_key_columns.len() != 1 {
        return Err(anyhow!(
            "staged rewrite requires a single-column primary key on `{}`",
            table.name
        ));
    }
    let pk = &table.primary_key_columns[0];
    if table
        .columns
        .iter()
        .any(|column| column.generated_sql.is_some() || !column.checks.is_empty())
        || !table.foreign_keys.is_empty()
        || !table.checks.is_empty()
    {
        return Err(anyhow!(
            "staged rewrite does not support generated columns, checks, or foreign keys on `{}`",
            table.name
        ));
    }
    if snapshot.indexes.iter().any(|index| {
        index.table_name.eq_ignore_ascii_case(&table.name) && !index.name.starts_with("pk_")
    }) {
        return Err(anyhow!(
            "staged rewrite does not support tables with indexes; drop indexes first or use exclusive ALTER"
        ));
    }

    let shadow = format!("__decentdb_rewrite_{}", sanitize(&table.name));
    let existing = db.execute(&format!(
        "SELECT shadow_name, last_pk, baseline_rows, phase FROM {STATE_TABLE} WHERE table_name = '{}'",
        escape(&table.name)
    ))?;
    let (resume, last_pk, baseline, phase) = if let Some(row) = existing.rows().first() {
        let values = row.values();
        let _shadow_name = text(&values[0])?;
        let last_pk = int(&values[1])?;
        let baseline = int(&values[2])?;
        let phase = text(&values[3])?;
        (true, last_pk, baseline, phase)
    } else {
        let baseline = count(db, &table.name)?;
        let columns = table
            .columns
            .iter()
            .filter(|column| !column.name.eq_ignore_ascii_case(column_name))
            .map(render_column)
            .collect::<Vec<_>>();
        if columns.is_empty() {
            return Err(anyhow!("cannot drop the last column"));
        }
        db.execute(&format!("CREATE TABLE {shadow} ({})", columns.join(", ")))?;
        db.execute(&format!(
            "INSERT INTO {STATE_TABLE} (table_name, column_name, shadow_name, last_pk, baseline_rows, phase) \
             VALUES ('{}', '{}', '{}', -9223372036854775808, {}, 'copying')",
            escape(&table.name),
            escape(column_name),
            shadow,
            baseline
        ))?;
        (false, i64::MIN, baseline, "copying".to_string())
    };
    if !resume && phase != "copying" {
        return Err(anyhow!("invalid staged rewrite state"));
    }
    let mut last_pk = last_pk;
    let copy_columns = table
        .columns
        .iter()
        .filter(|column| !column.name.eq_ignore_ascii_case(column_name))
        .map(|column| quote(&column.name))
        .collect::<Vec<_>>()
        .join(", ");

    if phase == "copying" {
        loop {
            if count(db, &table.name)? != baseline {
                db.execute(&format!("DROP TABLE IF EXISTS {shadow}"))?;
                db.execute(&format!(
                    "DELETE FROM {STATE_TABLE} WHERE table_name = '{}'",
                    escape(&table.name)
                ))?;
                return Err(anyhow!(
                    "concurrent writes changed `{}`; staged rewrite aborted",
                    table.name
                ));
            }
            let rows = db.execute_with_params(
                &format!(
                    "SELECT {copy_columns} FROM {} WHERE {} > $1 ORDER BY {} LIMIT $2",
                    quote(&table.name),
                    quote(pk),
                    quote(pk)
                ),
                &[Value::Int64(last_pk), Value::Int64(chunk_rows as i64)],
            )?;
            if rows.rows().is_empty() {
                break;
            }
            let insert = db.prepare(&format!(
                "INSERT INTO {shadow} ({copy_columns}) VALUES ({})",
                (1..=rows.columns().len())
                    .map(|index| format!("${index}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ))?;
            for row in rows.rows() {
                insert.execute(row.values())?;
                last_pk = int(&row.values()[0])?;
            }
            db.execute(&format!(
                "UPDATE {STATE_TABLE} SET last_pk = {last_pk}, phase = 'copying' WHERE table_name = '{}'",
                escape(&table.name)
            ))?;
            progress(&table.name, last_pk, baseline);
        }
        db.execute(&format!(
            "UPDATE {STATE_TABLE} SET phase = 'ready' WHERE table_name = '{}'",
            escape(&table.name)
        ))?;
    }

    if count(db, &table.name)? != baseline {
        db.execute(&format!("DROP TABLE IF EXISTS {shadow}"))?;
        db.execute(&format!(
            "DELETE FROM {STATE_TABLE} WHERE table_name = '{}'",
            escape(&table.name)
        ))?;
        return Err(anyhow!(
            "concurrent writes changed `{}`; staged rewrite aborted before cutover",
            table.name
        ));
    }
    let old = format!("{}__old", shadow);
    db.execute_batch(&format!(
        "BEGIN;\
         ALTER TABLE {} RENAME TO {};\
         DROP TABLE {};\
         ALTER TABLE {} RENAME TO {};\
         DELETE FROM {STATE_TABLE} WHERE table_name = '{}';\
         COMMIT;",
        quote(&table.name),
        quote(&old),
        quote(&old),
        quote(&shadow),
        quote(&table.name),
        escape(&table.name)
    ))
    .with_context(|| format!("cut over staged rewrite for {}", table.name))?;
    Ok(())
}

fn render_column(column: &decentdb::SchemaColumnInfo) -> String {
    let mut output = format!("{} {}", quote(&column.name), column.column_type);
    if !column.nullable {
        output.push_str(" NOT NULL");
    }
    if let Some(default) = &column.default_sql {
        output.push_str(&format!(" DEFAULT {default}"));
    }
    if column.primary_key {
        output.push_str(" PRIMARY KEY");
    }
    if column.unique {
        output.push_str(" UNIQUE");
    }
    output
}

fn count(db: &Db, table: &str) -> Result<i64> {
    let result = db.execute(&format!("SELECT COUNT(*) FROM {}", quote(table)))?;
    int(&result.rows()[0].values()[0])
}

fn sanitize(name: &str) -> String {
    name.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '_'
            }
        })
        .collect()
}

fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn escape(value: &str) -> String {
    value.replace('\'', "''")
}

fn text(value: &Value) -> Result<String> {
    match value {
        Value::Text(value) => Ok(value.clone()),
        other => Err(anyhow!("expected TEXT, got {other:?}")),
    }
}

fn int(value: &Value) -> Result<i64> {
    match value {
        Value::Int64(value) => Ok(*value),
        other => Err(anyhow!("expected INT64, got {other:?}")),
    }
}
