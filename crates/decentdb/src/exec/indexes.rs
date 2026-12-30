//! Thematic extraction (mechanical split; no behavior change).

use super::*;

fn raw_int64_index_key_from_row_bytes(
    runtime: &EngineRuntime,
    index: &IndexSchema,
    table: &TableSchema,
    row_bytes: &[u8],
    position: usize,
) -> Result<Option<i64>> {
    if let Some((_, _, span)) = Row::locate_field_span(row_bytes, position)? {
        if span.tag == crate::record::row::TAG_NULL {
            return Ok(None);
        }
        if span.tag == crate::record::row::TAG_INT64
            && let Some(value) = Row::decode_int64_span_payload(&row_bytes[span.start..span.end])
        {
            return Ok(Some(value));
        }
    }
    let decoded = Row::decode(row_bytes)?;
    match compute_index_key(runtime, index, table, decoded.values())? {
        Some(RuntimeBtreeKey::Int64(value)) => Ok(Some(value)),
        None => Ok(None),
        _ => Err(DbError::internal(
            "typed INT64 runtime index received an encoded key",
        )),
    }
}

fn raw_uuid_index_key_from_row_bytes(
    runtime: &EngineRuntime,
    index: &IndexSchema,
    table: &TableSchema,
    row_bytes: &[u8],
    position: usize,
) -> Result<Option<[u8; 16]>> {
    if let Some((_, _, span)) = Row::locate_field_span(row_bytes, position)? {
        if span.tag == crate::record::row::TAG_NULL {
            return Ok(None);
        }
        if span.tag == crate::record::row::TAG_UUID && span.end - span.start == 16 {
            let mut key = [0_u8; 16];
            key.copy_from_slice(&row_bytes[span.start..span.end]);
            return Ok(Some(key));
        }
    }
    let decoded = Row::decode(row_bytes)?;
    match compute_index_key(runtime, index, table, decoded.values())? {
        Some(RuntimeBtreeKey::Uuid(value)) => Ok(Some(value)),
        None => Ok(None),
        _ => Err(DbError::internal(
            "typed UUID runtime index received an encoded key",
        )),
    }
}

pub(crate) fn build_runtime_index(
    index: &IndexSchema,
    runtime: &EngineRuntime,
    page_size: u32,
) -> Result<RuntimeIndex> {
    let table = runtime.catalog.table(&index.table_name).ok_or_else(|| {
        DbError::corruption(format!(
            "index {} references missing table {}",
            index.name, index.table_name
        ))
    })?;
    let source = runtime.table_row_source(&index.table_name).ok_or_else(|| {
        DbError::corruption(format!("table data for {} is missing", index.table_name))
    })?;
    // Pre-parse expression and partial-predicate SQL once for the whole build
    // instead of re-parsing it (and re-building a one-row dataset) per row.
    // This is the dominant cost of expression and partial index builds
    // (DDB-114).
    let prepared_eval = PreparedIndexKeyEval::new(index, table)?;
    let compute_key =
        |runtime: &EngineRuntime, values: &[Value]| -> Result<Option<RuntimeBtreeKey>> {
            match prepared_eval.as_ref() {
                Some(evaluator) => {
                    if !evaluator.row_satisfies(runtime, values)? {
                        return Ok(None);
                    }
                    evaluator.key(runtime, values)
                }
                None => compute_index_key(runtime, index, table, values),
            }
        };

    match index.kind {
        IndexKind::Btree => {
            let int64_keys = btree_uses_typed_int64_keys(index, table);
            let uuid_keys = btree_uses_typed_uuid_keys(index, table);
            let mut covering = covering_payloads_for_index(index, table);
            let raw_single_position = (prepared_eval.is_none()
                && covering.is_none()
                && generated_columns_are_stored(table))
            .then(|| single_plain_index_column_position(index, table))
            .flatten();
            if index.unique && int64_keys {
                let mut keys = UniqueInt64Keys::new();
                if let (TableRowSource::Paged(manifest), Some(position)) =
                    (source, raw_single_position)
                {
                    manifest.visit_row_bytes(|row_id, row_bytes| {
                        let Some(key) = raw_int64_index_key_from_row_bytes(
                            runtime, index, table, row_bytes, position,
                        )?
                        else {
                            return Ok(());
                        };
                        if keys.insert(key, row_id).is_some() {
                            return Err(DbError::corruption(format!(
                                "unique index {} contains duplicate keys",
                                index.name
                            )));
                        }
                        Ok(())
                    })?;
                    return Ok(RuntimeIndex::Btree {
                        keys: RuntimeBtreeKeys::UniqueInt64(Arc::new(keys), BTreeSet::new()),
                        covering,
                    });
                }
                for row in source.rows() {
                    let row = row?;
                    let Some(key) = compute_key(runtime, row.values())? else {
                        continue;
                    };
                    let RuntimeBtreeKey::Int64(key) = key else {
                        return Err(DbError::internal(
                            "typed INT64 runtime index received an encoded key",
                        ));
                    };
                    if keys.insert(key, row.row_id()).is_some() {
                        return Err(DbError::corruption(format!(
                            "unique index {} contains duplicate keys",
                            index.name
                        )));
                    }
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) =
                            covering_payload_values_for_row(index, table, row.values())
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::UniqueInt64(Arc::new(keys), BTreeSet::new()),
                    covering,
                })
            } else if index.unique && uuid_keys {
                let mut keys = BTreeMap::<[u8; 16], i64>::new();
                if let (TableRowSource::Paged(manifest), Some(position)) =
                    (source, raw_single_position)
                {
                    manifest.visit_row_bytes(|row_id, row_bytes| {
                        let Some(key) = raw_uuid_index_key_from_row_bytes(
                            runtime, index, table, row_bytes, position,
                        )?
                        else {
                            return Ok(());
                        };
                        if keys.insert(key, row_id).is_some() {
                            return Err(DbError::corruption(format!(
                                "unique index {} contains duplicate keys",
                                index.name
                            )));
                        }
                        Ok(())
                    })?;
                    return Ok(RuntimeIndex::Btree {
                        keys: RuntimeBtreeKeys::UniqueUuid(Arc::new(keys), BTreeSet::new()),
                        covering,
                    });
                }
                for row in source.rows() {
                    let row = row?;
                    let Some(key) = compute_key(runtime, row.values())? else {
                        continue;
                    };
                    let RuntimeBtreeKey::Uuid(key) = key else {
                        return Err(DbError::internal(
                            "typed UUID runtime index received an encoded key",
                        ));
                    };
                    if keys.insert(key, row.row_id()).is_some() {
                        return Err(DbError::corruption(format!(
                            "unique index {} contains duplicate keys",
                            index.name
                        )));
                    }
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) =
                            covering_payload_values_for_row(index, table, row.values())
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::UniqueUuid(Arc::new(keys), BTreeSet::new()),
                    covering,
                })
            } else if index.unique {
                let mut keys = BTreeMap::<RuntimeEncodedKey, i64>::new();
                for row in source.rows() {
                    let row = row?;
                    let Some(key) = compute_key(runtime, row.values())? else {
                        continue;
                    };
                    let RuntimeBtreeKey::Encoded(key) = key else {
                        return Err(DbError::internal(
                            "encoded runtime index received an INT64 key",
                        ));
                    };
                    if keys.insert(key, row.row_id()).is_some() {
                        return Err(DbError::corruption(format!(
                            "unique index {} contains duplicate keys",
                            index.name
                        )));
                    }
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) =
                            covering_payload_values_for_row(index, table, row.values())
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::UniqueEncoded(Arc::new(keys), BTreeSet::new()),
                    covering,
                })
            } else if int64_keys {
                let mut keys = NonUniqueInt64Keys::new();
                if let (TableRowSource::Paged(manifest), Some(position)) =
                    (source, raw_single_position)
                {
                    manifest.visit_row_bytes(|row_id, row_bytes| {
                        if let Some(key) = raw_int64_index_key_from_row_bytes(
                            runtime, index, table, row_bytes, position,
                        )? {
                            keys.insert_row_id(key, row_id);
                        }
                        Ok(())
                    })?;
                    return Ok(RuntimeIndex::Btree {
                        keys: RuntimeBtreeKeys::NonUniqueInt64(Arc::new(keys), BTreeSet::new()),
                        covering,
                    });
                }
                for row in source.rows() {
                    let row = row?;
                    let Some(key) = compute_key(runtime, row.values())? else {
                        continue;
                    };
                    let RuntimeBtreeKey::Int64(key) = key else {
                        return Err(DbError::internal(
                            "typed INT64 runtime index received an encoded key",
                        ));
                    };
                    keys.insert_row_id(key, row.row_id());
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) =
                            covering_payload_values_for_row(index, table, row.values())
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::NonUniqueInt64(Arc::new(keys), BTreeSet::new()),
                    covering,
                })
            } else if uuid_keys {
                let mut keys = BTreeMap::<[u8; 16], Vec<i64>>::new();
                if let (TableRowSource::Paged(manifest), Some(position)) =
                    (source, raw_single_position)
                {
                    manifest.visit_row_bytes(|row_id, row_bytes| {
                        if let Some(key) = raw_uuid_index_key_from_row_bytes(
                            runtime, index, table, row_bytes, position,
                        )? {
                            keys.entry(key).or_default().push(row_id);
                        }
                        Ok(())
                    })?;
                    return Ok(RuntimeIndex::Btree {
                        keys: RuntimeBtreeKeys::NonUniqueUuid(Arc::new(keys), BTreeSet::new()),
                        covering,
                    });
                }
                for row in source.rows() {
                    let row = row?;
                    let Some(key) = compute_key(runtime, row.values())? else {
                        continue;
                    };
                    let RuntimeBtreeKey::Uuid(key) = key else {
                        return Err(DbError::internal(
                            "typed UUID runtime index received an encoded key",
                        ));
                    };
                    keys.entry(key).or_default().push(row.row_id());
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) =
                            covering_payload_values_for_row(index, table, row.values())
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::NonUniqueUuid(Arc::new(keys), BTreeSet::new()),
                    covering,
                })
            } else {
                let mut keys = BTreeMap::<RuntimeEncodedKey, RuntimeEncodedRowIds>::new();
                // Pre-parse the partial-index predicate once instead of
                // re-parsing the predicate SQL for every row in the table
                // (row_satisfies_index_predicate parses on each call). Also
                // pre-resolve the single indexed column position for the
                // common single-column plain-column index so the build loop
                // avoids per-row column lookups and Value clones.
                let predicate_expr = index
                    .predicate_sql
                    .as_ref()
                    .map(|sql| crate::sql::parser::parse_expression_sql(sql))
                    .transpose()?;
                let single_column_position = single_plain_index_column_position(index, table);
                let multi_column_positions = if single_column_position.is_none() {
                    plain_index_column_positions(index, table)
                } else {
                    None
                };
                let has_virtual_generated = !generated_columns_are_stored(table);
                if let TableRowSource::Paged(manifest) = source
                    && predicate_expr.is_none()
                    && covering.is_none()
                    && !has_virtual_generated
                    && let Some(position) = single_column_position
                    && table
                        .columns
                        .get(position)
                        .is_some_and(|column| column.column_type == ColumnType::Text)
                {
                    manifest.visit_row_bytes(|row_id, row_bytes| {
                        let key = match crate::record::row::Row::text_slice_at(row_bytes, position)?
                        {
                            crate::record::row::TextSliceAt::Text(text) => {
                                crate::record::key::encode_runtime_index_key_text(text)
                            }
                            crate::record::row::TextSliceAt::NullOrNonText => {
                                let projected = Row::decode_projection_sorted_unique_with_overflow::<
                                    page::InMemoryPageStore,
                                >(
                                    row_bytes, None, &[position]
                                )?;
                                encode_runtime_index_key(&projected[0])?
                            }
                            crate::record::row::TextSliceAt::NeedsFallback => {
                                let decoded = Row::decode(row_bytes)?;
                                let val = decoded.values().get(position).unwrap_or(&Value::Null);
                                encode_runtime_index_key(val)?
                            }
                        };
                        match keys.entry(key) {
                            std::collections::btree_map::Entry::Vacant(entry) => {
                                entry.insert(RuntimeEncodedRowIds::one(row_id));
                            }
                            std::collections::btree_map::Entry::Occupied(mut entry) => {
                                entry.get_mut().push(row_id);
                            }
                        }
                        Ok(())
                    })?;
                    return Ok(RuntimeIndex::Btree {
                        keys: RuntimeBtreeKeys::NonUniqueEncoded(
                            Arc::new(RuntimeEncodedPostings::new(keys)),
                            BTreeSet::new(),
                        ),
                        covering,
                    });
                }
                for row in source.rows() {
                    let row = row?;
                    let values = row.values();
                    if let Some(predicate_expr) = &predicate_expr {
                        let row_materialized = if has_virtual_generated {
                            let mut materialized = values.to_vec();
                            runtime.apply_virtual_generated_columns(table, &mut materialized)?;
                            Cow::Owned(materialized)
                        } else {
                            Cow::Borrowed(values)
                        };
                        let row_for_eval = row_materialized.as_ref();
                        let dataset = table_row_dataset(table, row_for_eval, &table.name);
                        let bindings = dataset.rows.first().map(Vec::as_slice).unwrap_or(&[]);
                        if !matches!(
                            runtime.eval_expr(
                                predicate_expr,
                                &dataset,
                                bindings,
                                &[],
                                &BTreeMap::new(),
                                None
                            )?,
                            Value::Bool(true)
                        ) {
                            continue;
                        }
                    }
                    let key = if let Some(position) = single_column_position {
                        // Fast path: encode the single indexed column value
                        // directly from the borrowed row slice, avoiding the
                        // intermediate Value clone that compute_index_values
                        // would perform.
                        encode_runtime_index_key(&values[position])?
                    } else if let Some(positions) = &multi_column_positions {
                        // Fast path for composite plain-column indexes: read
                        // each indexed column value by position and encode the
                        // composite key without building a Dataset.
                        let key_values: Vec<Value> = positions
                            .iter()
                            .map(|position| values.get(*position).cloned().unwrap_or(Value::Null))
                            .collect();
                        if index.unique && key_values.iter().any(|v| matches!(v, Value::Null)) {
                            continue;
                        }
                        RuntimeEncodedKey::from_vec(encode_composite_index_key_for_index(
                            index,
                            &key_values,
                        )?)
                    } else {
                        let Some(encoded) = compute_key(runtime, values)? else {
                            continue;
                        };
                        let RuntimeBtreeKey::Encoded(encoded) = encoded else {
                            return Err(DbError::internal(
                                "encoded runtime index received an INT64 key",
                            ));
                        };
                        encoded
                    };
                    match keys.entry(key) {
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            entry.insert(RuntimeEncodedRowIds::one(row.row_id()));
                        }
                        std::collections::btree_map::Entry::Occupied(mut entry) => {
                            entry.get_mut().push(row.row_id());
                        }
                    }
                    if let Some(covering) = covering.as_mut()
                        && let Some(values) = covering_payload_values_for_row(index, table, values)
                    {
                        covering.insert_row_values(row.row_id(), values);
                    }
                }
                Ok(RuntimeIndex::Btree {
                    keys: RuntimeBtreeKeys::NonUniqueEncoded(
                        Arc::new(RuntimeEncodedPostings::new(keys)),
                        BTreeSet::new(),
                    ),
                    covering,
                })
            }
        }
        IndexKind::Trigram => {
            let mut trigram = TrigramIndex::new(page_size, 100_000);
            let mut builder = TrigramIndexBuilder::new();
            // Fast path: trigram indexes are constrained by DDL to a single
            // plain text column with no predicate. Resolve its position once
            // and read the text directly, avoiding the per-row Dataset
            // construction in compute_index_values.
            let single_text_position = plain_single_text_index_column_position(index, table);
            let has_predicate = index.predicate_sql.is_some();
            let predicate_expr = index
                .predicate_sql
                .as_ref()
                .map(|sql| crate::sql::parser::parse_expression_sql(sql))
                .transpose()?;
            let has_virtual_generated = !generated_columns_are_stored(table);
            for row in source.rows() {
                let row = row?;
                let values = row.values();
                if has_predicate && let Some(predicate_expr) = &predicate_expr {
                    let row_materialized = if has_virtual_generated {
                        let mut materialized = values.to_vec();
                        runtime.apply_virtual_generated_columns(table, &mut materialized)?;
                        Cow::Owned(materialized)
                    } else {
                        Cow::Borrowed(values)
                    };
                    let row_for_eval = row_materialized.as_ref();
                    let dataset = table_row_dataset(table, row_for_eval, &table.name);
                    let bindings = dataset.rows.first().map(Vec::as_slice).unwrap_or(&[]);
                    if !matches!(
                        runtime.eval_expr(
                            predicate_expr,
                            &dataset,
                            bindings,
                            &[],
                            &BTreeMap::new(),
                            None
                        )?,
                        Value::Bool(true)
                    ) {
                        continue;
                    }
                }
                let text = if let Some(position) = single_text_position {
                    match values.get(position) {
                        Some(Value::Text(text)) => Some(text.clone()),
                        // NULL or non-text: skip, matching compute_index_values
                        // which would error on non-text for a trigram index.
                        _ => None,
                    }
                } else {
                    compute_index_values(runtime, index, table, values)?
                        .into_iter()
                        .next()
                        .and_then(|value| match value {
                            Value::Text(text) => Some(text),
                            _ => None,
                        })
                };
                if let Some(text) = text {
                    builder.insert(row.row_id() as u64, &text);
                }
            }
            builder.finish_into(&mut trigram)?;
            Ok(RuntimeIndex::Trigram { index: trigram })
        }
        IndexKind::Spatial => {
            let backend = spatial_index_backend(index, table)?;
            let mut spatial = SpatialRuntimeIndex::new(backend);
            for row in source.rows() {
                let row = row?;
                if let Some(value) =
                    spatial_index_value_for_row(runtime, index, table, row.values())?
                {
                    spatial.insert(row.row_id(), value).map_err(spatial_error)?;
                }
            }
            Ok(RuntimeIndex::Spatial { index: spatial })
        }
        IndexKind::FullText => {
            let config = index
                .full_text
                .clone()
                .ok_or_else(|| DbError::corruption("fulltext index is missing analyzer config"))?;
            let mut fulltext = FullTextIndexBuilder::with_capacity(config, source.row_count());
            // Fast path: fulltext indexes are constrained by DDL to plain text
            // columns with no predicate. Resolve their positions once and read
            // the text directly, avoiding the per-row Dataset construction in
            // full_text_fields_for_row / compute_index_values.
            let text_positions = plain_text_index_column_positions(index, table);
            let has_predicate = index.predicate_sql.is_some();
            let predicate_expr = index
                .predicate_sql
                .as_ref()
                .map(|sql| crate::sql::parser::parse_expression_sql(sql))
                .transpose()?;
            let has_virtual_generated = !generated_columns_are_stored(table);
            for row in source.rows() {
                let row = row?;
                let values = row.values();
                if has_predicate && let Some(predicate_expr) = &predicate_expr {
                    let row_materialized = if has_virtual_generated {
                        let mut materialized = values.to_vec();
                        runtime.apply_virtual_generated_columns(table, &mut materialized)?;
                        Cow::Owned(materialized)
                    } else {
                        Cow::Borrowed(values)
                    };
                    let row_for_eval = row_materialized.as_ref();
                    let dataset = table_row_dataset(table, row_for_eval, &table.name);
                    let bindings = dataset.rows.first().map(Vec::as_slice).unwrap_or(&[]);
                    if !matches!(
                        runtime.eval_expr(
                            predicate_expr,
                            &dataset,
                            bindings,
                            &[],
                            &BTreeMap::new(),
                            None
                        )?,
                        Value::Bool(true)
                    ) {
                        continue;
                    }
                }
                if let Some(positions) = &text_positions {
                    match positions.len() {
                        1 => {
                            let text_ref = positions
                                .first()
                                .and_then(|position| values.get(*position))
                                .and_then(|value| value.as_text());
                            let fields = [text_ref];
                            fulltext.add_row(row.row_id() as u64, &fields);
                        }
                        2 => {
                            let fields = [
                                values.get(positions[0]).and_then(Value::as_text),
                                values.get(positions[1]).and_then(Value::as_text),
                            ];
                            fulltext.add_row(row.row_id() as u64, &fields);
                        }
                        _ => {
                            let field_refs: Vec<Option<&str>> = positions
                                .iter()
                                .map(|position| match values.get(*position) {
                                    Some(Value::Text(text)) => Some(text.as_str()),
                                    _ => None,
                                })
                                .collect();
                            fulltext.add_row(row.row_id() as u64, &field_refs);
                        }
                    }
                } else {
                    let fields = full_text_fields_for_row(runtime, index, table, values)?;
                    let field_refs = fields.iter().map(Option::as_deref).collect::<Vec<_>>();
                    fulltext.add_row(row.row_id() as u64, &field_refs);
                }
            }
            Ok(RuntimeIndex::FullText {
                index: fulltext.finish(),
            })
        }
    }
}

impl EngineRuntime {
    pub(crate) fn refresh_paged_lookup_cache_and_pk_index(
        &mut self,
        db: &crate::db::Db,
        store: &DbTxnPageStore<'_>,
        table_name: &str,
        state: PersistedTableState,
    ) -> Result<Option<PageId>> {
        let needs_locator_cache = self.should_cache_deferred_paged_row_locators(table_name);
        if !db.config().persistent_pk_index && !needs_locator_cache {
            self.deferred_paged_row_locator_caches_mut()
                .remove(table_name);
            return Ok(None);
        }

        let chunk_payloads = read_paged_table_chunk_payloads(store, state)?;
        self.refresh_paged_lookup_cache_and_pk_index_from_chunks(
            db,
            table_name,
            state,
            &chunk_payloads,
        )
    }
    pub(crate) fn refresh_paged_lookup_cache_and_pk_index_from_chunks(
        &mut self,
        db: &crate::db::Db,
        table_name: &str,
        state: PersistedTableState,
        chunk_payloads: &[TablePageManifestChunk],
    ) -> Result<Option<PageId>> {
        let needs_locator_cache = self.should_cache_deferred_paged_row_locators(table_name)
            && state.row_count <= super::DEFERRED_PAGED_ROW_LOCATOR_CACHE_MAX_ROWS;
        if needs_locator_cache {
            self.cache_deferred_paged_row_locators(table_name, state, chunk_payloads)?;
        } else {
            // Building locators scans every chunk and row. That is cheaper
            // than materializing the table when the manifest fits the cache,
            // but it must not become an O(N) tax on every single-row write to
            // a large table. Deferred reads can still materialize on demand.
            self.deferred_paged_row_locator_caches_mut()
                .remove(table_name);
        }

        if db.config().persistent_pk_index {
            build_persistent_pk_index_root_from_chunk_payloads(db, chunk_payloads)
        } else {
            Ok(None)
        }
    }
    pub(crate) fn refresh_paged_lookup_cache_and_pk_index_from_manifest(
        &mut self,
        db: &crate::db::Db,
        table_name: &str,
        state: PersistedTableState,
        chunk_payloads: &[TablePageManifestChunk],
        rows: &TablePageDirectory,
    ) -> Result<Option<PageId>> {
        let needs_locator_cache = self.should_cache_deferred_paged_row_locators(table_name)
            && state.row_count <= super::DEFERRED_PAGED_ROW_LOCATOR_CACHE_MAX_ROWS;
        if needs_locator_cache {
            let cache = match super::build_deferred_paged_row_locator_cache_from_directory(
                state,
                chunk_payloads,
                rows,
            )? {
                Some(cache) => cache,
                None => super::build_deferred_paged_row_locator_cache(state, chunk_payloads)?,
            };
            self.deferred_paged_row_locator_caches_mut()
                .insert(table_name.to_string(), Arc::new(cache));
        } else {
            self.deferred_paged_row_locator_caches_mut()
                .remove(table_name);
        }

        if db.config().persistent_pk_index {
            build_persistent_pk_index_root_from_chunk_payloads(db, chunk_payloads)
        } else {
            Ok(None)
        }
    }

    pub(crate) fn refresh_paged_lookup_cache_and_incremental_pk_index(
        &mut self,
        db: &crate::db::Db,
        table_name: &str,
        state: PersistedTableState,
        chunk_payloads: &[TablePageManifestChunk],
        previous_chunks: &[TablePageManifestChunk],
        previous_root: Option<PageId>,
    ) -> Result<Option<PageId>> {
        let needs_locator_cache = self.should_cache_deferred_paged_row_locators(table_name)
            && state.row_count <= super::DEFERRED_PAGED_ROW_LOCATOR_CACHE_MAX_ROWS;
        if needs_locator_cache {
            self.cache_deferred_paged_row_locators(table_name, state, chunk_payloads)?;
        } else {
            self.deferred_paged_row_locator_caches_mut()
                .remove(table_name);
        }

        if !db.config().persistent_pk_index {
            return Ok(None);
        }
        let mut store = DbTxnPageStore { db };
        crate::exec::pk_locator_index::update_paged_row_locator_index(
            &mut store,
            Some(previous_chunks),
            chunk_payloads,
            previous_root,
        )
    }

    /// Rebuilds runtime indexes whose tombstone sets have grown large.
    ///
    /// `RuntimeBtreeKeys` keeps deleted row ids in a separate set so a delete
    /// never has to copy-on-write the key map itself. An explicit write
    /// transaction then clones the runtime index (for reader isolation), which
    /// copies that set. Purging it at commit keeps the per-statement clone
    /// bounded instead of growing with every delete in the table's lifetime
    /// (DDB-124).
    pub(crate) fn compact_runtime_index_tombstones(&mut self) -> Result<()> {
        const TOMBSTONE_COMPACTION_THRESHOLD: usize = 32;
        let names = self
            .catalog
            .indexes
            .values()
            .filter(|index| self.tables.contains_key(&index.table_name))
            .filter(|index| {
                self.index(&index.name).is_some_and(|runtime| {
                    runtime.deleted_row_id_count() > TOMBSTONE_COMPACTION_THRESHOLD
                })
            })
            .map(|index| index.name.clone())
            .collect::<Vec<_>>();
        for name in names {
            if let Some(index) = self.index_mut(&name) {
                index.purge_deleted_row_ids();
            }
        }
        Ok(())
    }

    pub(crate) fn rebuild_indexes(&mut self, page_size: u32) -> Result<()> {
        let indexes = self.catalog.indexes.values().cloned().collect::<Vec<_>>();
        let mut rebuilt: BTreeMap<String, Arc<RuntimeIndex>> = BTreeMap::new();
        for index in indexes {
            rebuilt.insert(
                index.name.clone(),
                Arc::new(build_runtime_index(&index, self, page_size)?),
            );
        }
        *self.indexes_mut() = rebuilt;
        for index in self.catalog_mut().indexes.values_mut() {
            index.fresh = true;
        }
        self.manifest_template = None;
        self.index_state_epoch = self.index_state_epoch.wrapping_add(1);
        Ok(())
    }
    pub(crate) fn rebuild_index(&mut self, name: &str, page_size: u32) -> Result<()> {
        let index = self
            .catalog
            .index(name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown index {name}")))?;
        let rebuilt = build_runtime_index(&index, self, page_size)?;
        self.indexes_mut()
            .insert(name.to_string(), Arc::new(rebuilt));
        if let Some(index) = self.catalog_mut().indexes.get_mut(name) {
            index.fresh = true;
        }
        self.manifest_template = None;
        self.index_state_epoch = self.index_state_epoch.wrapping_add(1);
        Ok(())
    }
    pub(crate) fn verify_index(&self, name: &str, page_size: u32) -> Result<()> {
        self.catalog
            .index(name)
            .ok_or_else(|| DbError::sql(format!("unknown index {name}")))?;
        let existing_count = self.index(name).map_or(0, runtime_index_entry_count);
        let existing_signature = self.index(name).map_or(0, RuntimeIndex::content_signature);
        let mut rebuilt = self.clone();
        rebuilt.rebuild_index(name, page_size)?;
        let actual_count = rebuilt.index(name).map_or(0, runtime_index_entry_count);
        let actual_signature = rebuilt
            .index(name)
            .map_or(0, RuntimeIndex::content_signature);
        if existing_count != actual_count || existing_signature != actual_signature {
            return Err(DbError::corruption(format!(
                "index {name} verification failed: expected {existing_count} entries/signature {existing_signature:016x}, rebuilt {actual_count}/{actual_signature:016x}"
            )));
        }
        Ok(())
    }
    pub(super) fn mark_indexes_stale_for_table(&mut self, table_name: &str) {
        if self.visible_table_is_temporary(table_name) {
            return;
        }
        let Some(table_name) = self.canonical_catalog_table_name(table_name) else {
            return;
        };
        let index_names = self
            .catalog
            .indexes
            .values()
            .filter(|index| identifiers_equal(&index.table_name, &table_name))
            .map(|index| index.name.clone())
            .collect::<Vec<_>>();
        self.mark_named_indexes_stale(&index_names);
    }
    /// Mark only the named indexes (and their catalog entries) as stale,
    /// discarding any in-memory runtime index for them. Used when a DML
    /// successfully incrementally updates some indexes on a table but fails to
    /// incrementally update others — the successful ones stay fresh and the
    /// failed ones are rebuilt on next access.
    pub(super) fn mark_named_indexes_stale(&mut self, index_names: &[String]) {
        if index_names.is_empty() {
            return;
        }
        let mut changed = false;
        let mut statistics_removed = false;
        {
            let catalog = self.catalog_mut();
            for name in index_names {
                statistics_removed |= catalog.index_stats.remove(name).is_some();
                if let Some(index) = catalog.indexes.get_mut(name)
                    && index.fresh
                {
                    index.fresh = false;
                    changed = true;
                }
            }
        }
        for name in index_names {
            self.pending_index_stats.remove(name);
        }
        if changed || statistics_removed {
            self.manifest_template = None;
        }
        if changed {
            // A stale index must never be served from a native on-disk tree.
            for name in index_names {
                self.catalog_mut().native_index_roots.remove(name);
            }
        }
        let indexes = self.indexes_mut();
        let mut any_removed = false;
        for name in index_names {
            if indexes.remove(name).is_some() {
                any_removed = true;
            }
        }
        if changed || any_removed {
            self.index_state_epoch = self.index_state_epoch.wrapping_add(1);
        }
    }
    #[must_use]
    pub(crate) fn has_native_index_root(&self, index_name: &str) -> bool {
        self.catalog.native_index_roots.contains_key(index_name)
    }

    pub(crate) fn record_native_index_delta(
        &mut self,
        index_name: &str,
        key: &RuntimeBtreeKey,
        row_id: i64,
        insert: bool,
    ) -> Result<()> {
        if !self.catalog.native_index_roots.contains_key(index_name) {
            return Ok(());
        }
        let index_key = match key {
            RuntimeBtreeKey::Int64(value) => encode_runtime_index_key(&Value::Int64(*value))?,
            RuntimeBtreeKey::Uuid(value) => encode_runtime_index_key(&Value::Uuid(*value))?,
            RuntimeBtreeKey::Encoded(key) => key.clone(),
        };
        self.push_native_index_delta(index_name, index_key, row_id, insert);
        Ok(())
    }

    pub(crate) fn record_native_index_delta_owned(
        &mut self,
        index_name: &str,
        key: RuntimeBtreeKey,
        row_id: i64,
        insert: bool,
    ) -> Result<()> {
        if !self.catalog.native_index_roots.contains_key(index_name) {
            return Ok(());
        }
        let index_key = match key {
            RuntimeBtreeKey::Int64(value) => encode_runtime_index_key(&Value::Int64(value))?,
            RuntimeBtreeKey::Uuid(value) => encode_runtime_index_key(&Value::Uuid(value))?,
            RuntimeBtreeKey::Encoded(key) => key,
        };
        self.push_native_index_delta(index_name, index_key, row_id, insert);
        Ok(())
    }

    fn push_native_index_delta(
        &mut self,
        index_name: &str,
        index_key: RuntimeEncodedKey,
        row_id: i64,
        insert: bool,
    ) {
        // The incrementally updated native tree no longer matches the catalog
        // statistics captured by the last snapshot build (DDB-123).
        if self.catalog_mut().index_stats.remove(index_name).is_some() {
            self.manifest_template = None;
        }
        self.pending_index_stats.remove(index_name);
        self.native_index_deltas
            .entry(index_name.to_string())
            .or_default()
            .push(crate::exec::NativeIndexDelta {
                index_key,
                row_id,
                insert,
            });
    }

    pub(super) fn prepare_insert_index_updates(
        &mut self,
        table_name: &str,
        row: &StoredRow,
        page_size: u32,
    ) -> Result<Vec<PendingIndexInsert>> {
        if self.visible_table_is_temporary(table_name) {
            return Ok(Vec::new());
        }
        let Some(canonical_table_name) = self.canonical_catalog_table_name(table_name) else {
            return Ok(Vec::new());
        };
        let table = self
            .table_schema(table_name)
            .cloned()
            .ok_or_else(|| DbError::sql(format!("unknown table {table_name}")))?;
        let indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| {
                identifiers_equal(&index.table_name, &canonical_table_name) && index.fresh
            })
            .cloned()
            .collect::<Vec<_>>();
        let mut updates = Vec::new();

        for index in indexes {
            if index.kind == IndexKind::Btree
                && !self.indexes.contains_key(&index.name)
                && self.has_native_index_root(&index.name)
            {
                // Native on-disk B+Tree: compute the entry key directly and
                // queue the delta; no runtime key container is materialized.
                if let Some(key) = compute_index_key(self, &index, &table, &row.values)? {
                    updates.push(PendingIndexInsert::NativeBtree {
                        name: index.name.clone(),
                        key,
                        row_id: row.row_id,
                    });
                }
                continue;
            }
            if !self.indexes.contains_key(&index.name) {
                self.rebuild_index(&index.name, page_size)?;
            }

            match index.kind {
                IndexKind::Btree => {
                    let Some(key) = compute_index_key(self, &index, &table, &row.values)? else {
                        continue;
                    };
                    if index.unique {
                        self.remove_tombstoned_unique_btree_entries_for_insert(
                            &canonical_table_name,
                            &index,
                            &key,
                        )?;
                    }
                    updates.push(PendingIndexInsert::Btree {
                        name: index.name.clone(),
                        key,
                        row_id: row.row_id,
                        covering_values: covering_payload_values_for_row(
                            &index,
                            &table,
                            &row.values,
                        ),
                    });
                }
                IndexKind::Trigram => {
                    if !row_satisfies_index_predicate(self, &index, &table, &row.values)? {
                        continue;
                    }
                    let Some(text) = compute_index_values(self, &index, &table, &row.values)?
                        .into_iter()
                        .next()
                    else {
                        continue;
                    };
                    let Value::Text(text) = text else {
                        if matches!(text, Value::Null) {
                            continue;
                        }
                        return Err(DbError::constraint(
                            "trigram index requires a single text expression",
                        ));
                    };
                    updates.push(PendingIndexInsert::Trigram {
                        name: index.name.clone(),
                        row_id: row.row_id as u64,
                        text,
                    });
                }
                IndexKind::Spatial => {
                    if let Some(value) =
                        spatial_index_value_for_row(self, &index, &table, &row.values)?
                    {
                        updates.push(PendingIndexInsert::Spatial {
                            name: index.name.clone(),
                            row_id: row.row_id,
                            value,
                        });
                    }
                }
                IndexKind::FullText => {
                    if !row_satisfies_index_predicate(self, &index, &table, &row.values)? {
                        continue;
                    }
                    let fields = full_text_fields_for_row(self, &index, &table, &row.values)?;
                    updates.push(PendingIndexInsert::FullText {
                        name: index.name.clone(),
                        row_id: row.row_id as u64,
                        fields,
                    });
                }
            }
        }

        Ok(updates)
    }
    fn remove_tombstoned_unique_btree_entries_for_insert(
        &mut self,
        table_name: &str,
        index: &IndexSchema,
        key: &RuntimeBtreeKey,
    ) -> Result<()> {
        let Some(row_source) = self.visible_table_row_source(table_name) else {
            return Ok(());
        };
        if !row_source.has_tombstoned_rows() {
            return Ok(());
        }
        let Some(RuntimeIndex::Btree { keys, .. }) = self.index(&index.name) else {
            return Ok(());
        };
        let mut stale_row_ids = Vec::new();
        for row_id in keys.row_ids_for_key(key) {
            if row_source.row_by_id(row_id)?.is_none() {
                stale_row_ids.push(row_id);
            }
        }
        if stale_row_ids.is_empty() {
            return Ok(());
        }
        let Some(RuntimeIndex::Btree { keys, covering }) = self.index_mut(&index.name) else {
            return Ok(());
        };
        for row_id in stale_row_ids {
            keys.remove_row_id(key, row_id)?;
            if let Some(covering) = covering.as_mut() {
                covering.remove_row_id(row_id);
            }
        }
        Ok(())
    }
    pub(super) fn apply_insert_index_updates(
        &mut self,
        updates: Vec<PendingIndexInsert>,
    ) -> Result<()> {
        for update in updates {
            match update {
                PendingIndexInsert::NativeBtree { name, key, row_id } => {
                    self.record_native_index_delta(&name, &key, row_id, true)?;
                }
                PendingIndexInsert::Btree {
                    name,
                    key,
                    row_id,
                    covering_values,
                } => {
                    self.record_native_index_delta(&name, &key, row_id, true)?;
                    match self.index_mut(&name) {
                        Some(RuntimeIndex::Btree { keys, covering }) => {
                            keys.insert_row_id(key, row_id)?;
                            if let (Some(covering), Some(values)) =
                                (covering.as_mut(), covering_values)
                            {
                                covering.insert_row_values(row_id, values);
                            }
                        }
                        Some(_) => {
                            return Err(DbError::internal(format!(
                                "runtime index {name} is not a BTREE index"
                            )));
                        }
                        None => {
                            return Err(DbError::internal(format!(
                                "runtime index {name} is missing"
                            )));
                        }
                    }
                }
                PendingIndexInsert::Trigram { name, row_id, text } => match self.index_mut(&name) {
                    Some(RuntimeIndex::Trigram { index }) => {
                        index.queue_insert(row_id, &text);
                    }
                    Some(_) => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is not a trigram index"
                        )));
                    }
                    None => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is missing"
                        )));
                    }
                },
                PendingIndexInsert::Spatial {
                    name,
                    row_id,
                    value,
                } => match self.index_mut(&name) {
                    Some(RuntimeIndex::Spatial { index }) => {
                        index.insert(row_id, value).map_err(spatial_error)?;
                    }
                    Some(_) => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is not a SPATIAL index"
                        )));
                    }
                    None => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is missing"
                        )));
                    }
                },
                PendingIndexInsert::FullText {
                    name,
                    row_id,
                    fields,
                } => match self.index_mut(&name) {
                    Some(RuntimeIndex::FullText { index }) => {
                        let refs = fields.iter().map(Option::as_deref).collect::<Vec<_>>();
                        index.insert_document(row_id, &refs);
                    }
                    Some(_) => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is not a fulltext index"
                        )));
                    }
                    None => {
                        return Err(DbError::internal(format!(
                            "runtime index {name} is missing"
                        )));
                    }
                },
            }
        }
        Ok(())
    }
    pub(crate) fn indexes_for_table(&self, table_name: &str) -> Vec<&IndexSchema> {
        let (qualifier, object) = compat_schema_qualified_name(table_name);
        let mut indexes = self
            .catalog
            .indexes
            .values()
            .filter(|index| {
                qualifier != Some(CompatSchemaQualifier::Temp)
                    && identifiers_equal(&index.table_name, object)
            })
            .chain(self.temp_indexes.values().filter(|index| {
                qualifier != Some(CompatSchemaQualifier::Main)
                    && identifiers_equal(&index.table_name, object)
            }))
            .collect::<Vec<_>>();
        indexes.sort_by(|left, right| left.name.cmp(&right.name));
        indexes
    }
    pub(crate) fn index_by_name(&self, index_name: &str) -> Option<&IndexSchema> {
        let (qualifier, object) = compat_schema_qualified_name(index_name);
        match qualifier {
            Some(CompatSchemaQualifier::Main) => map_get_ci(&self.catalog.indexes, object),
            Some(CompatSchemaQualifier::Temp) => map_get_ci(&self.temp_indexes, object),
            None => map_get_ci(&self.catalog.indexes, object)
                .or_else(|| map_get_ci(&self.temp_indexes, object)),
        }
    }
}
