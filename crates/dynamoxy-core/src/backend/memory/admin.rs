//! Table administration: create, update, delete, describe and list tables; Time to Live; tags;
//! point-in-time recovery; backups and restores.
//!
//! Tables hold items immediately. Like DynamoDB, `CreateTable` reports `CREATING`, `UpdateTable`
//! `UPDATING` and `DeleteTable` `DELETING`, while `DescribeTable` afterwards reports `ACTIVE`
//! (or `ResourceNotFoundException`), so code that waits for a table works unchanged.
//!
//! A created table, and a global index added to one, is `CREATING` in the first `DescribeTable`
//! after it and `ACTIVE` from the second on, the way a caller that polls until it is active sees
//! it (the client's waiter polls the in-memory backend without sleeping). Until then DynamoDB
//! refuses to change or delete the table and to read or write its items, as if it did not exist
//! (`State::table`). An added index takes one `DescribeTable` more: the first sees the table
//! `UPDATING` while DynamoDB allocates the index, the second `ACTIVE` with the index backfilling,
//! and the third the index `ACTIVE`. Until then no other index can be added or deleted and the table
//! cannot be deleted; the index itself can be deleted while it backfills, not before. Measured in
//! eu-north-1 on 2026-10-31 and 2026-12-23 (round 4), docs/parity.
//!
//! Time to Live changes once an hour, and point-in-time recovery keeps the history of the
//! recovery period (`table::Pitr`), as DynamoDB documents them.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use super::table::{Index, KeyInfo, Pitr, TTL_CHANGE_INTERVAL, Table};
use super::{Backup, State, random_hex};
use crate::error::{Error, Result, ServiceError};
use crate::types::{
    AttributeDefinition, BackupDescription, BackupDetails, BackupStatus, BackupType, BackupTypeFilter, BillingMode,
    ContinuousBackupsDescription, ContinuousBackupsStatus, CreateTableInput, GlobalSecondaryIndex,
    GlobalSecondaryIndexUpdate, IndexStatus, ListBackupsInput, ListBackupsOutput, ListTablesInput, ListTablesOutput,
    ListTagsOutput, OnDemandThroughput, Projection, ProjectionType, RestoreOverrides, RestoreTableFromBackupInput,
    RestoreTableToPointInTimeInput, SseDescription, SseSpecification, TableDescription, TableStatus,
    TimeToLiveDescription, TimeToLiveStatus, UpdateTableInput, UpdateTimeToLiveInput,
};

fn invalid(message: impl Into<String>) -> Error {
    Error::validation_exception(message)
}

fn parameter_error(message: impl std::fmt::Display) -> Error {
    invalid(format!("One or more parameter values were invalid: {message}"))
}

/// Checks a table or index name (3-255 characters: letters, digits, `_`, `-`, `.`).
pub fn check_name(name: &str, field: &str) -> Result<()> {
    if name.len() < 3 || name.len() > 255 {
        let bound = if name.len() < 3 { "greater than or equal to 3" } else { "less than or equal to 255" };
        return Err(invalid(format!(
            "1 validation error detected: Value '{name}' at '{field}' failed to satisfy constraint: Member must have length {bound}"
        )));
    }
    if !name.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')) {
        return Err(invalid(format!(
            "1 validation error detected: Value '{name}' at '{field}' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
        )));
    }
    Ok(())
}

fn check_projection(projection: &Projection) -> Result<()> {
    match projection.projection_type {
        ProjectionType::Include if projection.non_key_attributes.is_empty() => {
            Err(parameter_error("NonKeyAttributes must be specified when ProjectionType is INCLUDE"))
        }
        ProjectionType::All | ProjectionType::KeysOnly if !projection.non_key_attributes.is_empty() => {
            Err(parameter_error(format!(
                "ProjectionType is {}, but NonKeyAttributes is specified",
                projection.projection_type.as_str()
            )))
        }
        _ => Ok(()),
    }
}

fn sse_description(specification: Option<&SseSpecification>) -> Option<SseDescription> {
    specification.filter(|specification| specification.enabled).map(|specification| SseDescription {
        status: Some("ENABLED".into()),
        sse_type: Some(specification.sse_type.clone().unwrap_or_else(|| "KMS".into())),
        kms_master_key_arn: Some(
            specification
                .kms_master_key_id
                .clone()
                .unwrap_or_else(|| "arn:aws:kms:us-east-1:000000000000:key/aws-managed-dynamodb".into()),
        ),
    })
}

/// `CreateTable`.
pub fn create_table(state: &mut State, input: CreateTableInput) -> Result<TableDescription> {
    check_name(&input.table_name, "tableName")?;
    let mut defined = BTreeSet::new();
    for definition in &input.attribute_definitions {
        if !defined.insert(definition.name.as_str()) {
            return Err(parameter_error(format!("Duplicate AttributeName: {}", definition.name)));
        }
    }
    let key = KeyInfo::new(&input.key_schema, &input.attribute_definitions)?;
    match (input.billing_mode, input.provisioned_throughput) {
        (BillingMode::Provisioned, None) => {
            return Err(parameter_error(
                "ReadCapacityUnits and WriteCapacityUnits must both be specified when BillingMode is PROVISIONED",
            ));
        }
        (BillingMode::PayPerRequest, Some(_)) => {
            return Err(parameter_error(
                "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST",
            ));
        }
        _ => {}
    }
    if input.global_secondary_indexes.len() > 20 {
        return Err(parameter_error("GlobalSecondaryIndex count exceeds the per-table limit of 20"));
    }
    if input.local_secondary_indexes.len() > 5 {
        return Err(parameter_error("Table has more than 5 LocalSecondaryIndexes"));
    }
    let mut used: BTreeSet<String> = key.names().into_iter().map(str::to_owned).collect();
    let mut index_names = BTreeSet::new();
    let mut indexes = Vec::new();
    for local in &input.local_secondary_indexes {
        check_name(&local.index_name, "indexName")?;
        check_projection(&local.projection)?;
        if key.sort.is_none() {
            return Err(parameter_error(
                "Table KeySchema does not have a range key, which is required when specifying a LocalSecondaryIndex",
            ));
        }
        if local.key_schema.sort_key.is_none() {
            return Err(parameter_error(format!(
                "Index KeySchema does not have a range key for index: {}",
                local.index_name
            )));
        }
        if local.key_schema.partition_key != key.partition.name {
            return Err(parameter_error(format!(
                "Index KeySchema does not have the same leading hash key as table KeySchema for index: {}. index hash key: {}, table hash key: {}",
                local.index_name, local.key_schema.partition_key, key.partition.name
            )));
        }
        if !index_names.insert(local.index_name.clone()) {
            return Err(parameter_error(format!("Duplicate index name: {}", local.index_name)));
        }
        let index_key = KeyInfo::new(&local.key_schema, &input.attribute_definitions)?;
        used.extend(index_key.names().into_iter().map(str::to_owned));
        indexes.push(Index {
            name: local.index_name.clone(),
            global: false,
            key: index_key,
            projection: local.projection.clone(),
            entries: BTreeSet::new(),
            size_bytes: 0,
            status: IndexStatus::Active,
            provisioned_throughput: None,
            on_demand_throughput: None,
        });
    }
    for global in &input.global_secondary_indexes {
        check_name(&global.index_name, "indexName")?;
        check_projection(&global.projection)?;
        if !index_names.insert(global.index_name.clone()) {
            return Err(parameter_error(format!("Duplicate index name: {}", global.index_name)));
        }
        match (input.billing_mode, global.provisioned_throughput) {
            (BillingMode::Provisioned, None) => {
                return Err(parameter_error(format!(
                    "ProvisionedThroughput is not specified for index: {}",
                    global.index_name
                )));
            }
            (BillingMode::PayPerRequest, Some(_)) => {
                return Err(parameter_error(
                    "ProvisionedThroughput should not be specified for index when BillingMode is PAY_PER_REQUEST",
                ));
            }
            _ => {}
        }
        let index_key = KeyInfo::new(&global.key_schema, &input.attribute_definitions)?;
        used.extend(index_key.names().into_iter().map(str::to_owned));
        indexes.push(Index {
            name: global.index_name.clone(),
            global: true,
            key: index_key,
            projection: global.projection.clone(),
            entries: BTreeSet::new(),
            size_bytes: 0,
            status: IndexStatus::Active,
            provisioned_throughput: global.provisioned_throughput,
            on_demand_throughput: global.on_demand_throughput,
        });
    }
    let unused: Vec<&str> = defined.iter().copied().filter(|name| !used.contains(*name)).collect();
    if !unused.is_empty() {
        let mut all: Vec<&str> = defined.iter().copied().collect();
        all.sort_unstable();
        return Err(parameter_error(format!(
            "Some AttributeDefinitions are not used. AttributeDefinitions: [{}], keys used: [{}]",
            all.join(", "),
            used.iter().map(String::as_str).collect::<Vec<_>>().join(", ")
        )));
    }
    if let Some(stream) = &input.stream_specification
        && stream.enabled
        && stream.view_type.is_none()
    {
        return Err(parameter_error("StreamViewType is required when StreamEnabled is true"));
    }
    check_tags(&input.tags)?;
    if state.tables.contains_key(&input.table_name) {
        return Err(ServiceError::resource_in_use(format!("Table already exists: {}", input.table_name)).into());
    }
    let created = state.clock.now();
    let arn = format!("arn:aws:dynamodb:{}:{}:table/{}", state.region, state.account_id, input.table_name);
    let stream_enabled = input.stream_specification.is_some_and(|stream| stream.enabled);
    let table = Table {
        name: input.table_name.clone(),
        arn,
        id: format!("{}-{}-{}-{}-{}", random_hex(8), random_hex(4), random_hex(4), random_hex(4), random_hex(12)),
        created,
        key,
        attribute_definitions: input.attribute_definitions,
        items: BTreeMap::new(),
        size_bytes: 0,
        indexes,
        billing_mode: input.billing_mode,
        provisioned_throughput: input.provisioned_throughput,
        on_demand_throughput: input.on_demand_throughput,
        stream_specification: input.stream_specification,
        stream_label: stream_enabled.then(|| stream_label(created)),
        sse: sse_description(input.sse_specification.as_ref()),
        table_class: input.table_class,
        deletion_protection: input.deletion_protection_enabled,
        ttl_attribute: None,
        tags: input.tags,
        ttl_changed_at: None,
        pitr: None,
        describes_until_active: Cell::new(CREATING_DESCRIBES),
        index_describes_until_active: 0,
    };
    let description = table.describe(TableStatus::Creating);
    state.tables.insert(input.table_name, table);
    Ok(description)
}

fn stream_label(at: f64) -> String {
    let seconds = at as i64;
    let millis = ((at - seconds as f64) * 1000.0) as i64;
    format!("{seconds}.{millis:03}")
}

/// The refusal of a call that names a table that does not exist.
pub fn not_found(table_name: &str) -> Error {
    ServiceError::resource_not_found(format!("Requested resource not found: Table: {table_name} not found")).into()
}

/// `DescribeTable` calls until a created table is `ACTIVE`: the first sees it `CREATING`, the
/// next one `ACTIVE`.
const CREATING_DESCRIBES: u8 = 2;

/// `DescribeTable` calls until an added global index is `ACTIVE`: the first sees the table
/// `UPDATING`, the second the table `ACTIVE` and the index backfilling, the next one the index
/// `ACTIVE`.
const INDEX_CREATING_DESCRIBES: u8 = 3;

/// Whether DynamoDB is still allocating an added index (it does not backfill yet).
fn allocating_index(table: &Table) -> bool {
    table.index_describes_until_active > 1
}

/// `DescribeTable`: each call counts towards a table or index being created becoming active.
pub fn describe_table(state: &mut State, table_name: &str) -> Result<TableDescription> {
    let table = state.tables.get_mut(table_name).ok_or_else(|| not_found(table_name))?;
    table.describes_until_active.set(table.describes_until_active.get().saturating_sub(1));
    if table.index_describes_until_active > 0 {
        table.index_describes_until_active -= 1;
        if table.index_describes_until_active == 0 {
            for index in &mut table.indexes {
                index.status = IndexStatus::Active;
            }
        }
    }
    Ok(table.describe(if table.describes_until_active.get() > 0 {
        TableStatus::Creating
    } else if allocating_index(table) {
        TableStatus::Updating
    } else {
        TableStatus::Active
    }))
}

/// DynamoDB's refusal to change a table it is still creating (measured, docs/parity).
fn being_created(table: &Table) -> Error {
    ServiceError::new(
        "ResourceInUseException",
        format!("Attempt to change a resource which is still in use: Table is being created: {}", table.name),
    )
    .into()
}

/// `DeleteTable`.
pub fn delete_table(state: &mut State, table_name: &str) -> Result<TableDescription> {
    let table = state.tables.get(table_name).ok_or_else(|| not_found(table_name))?;
    if table.deletion_protection {
        return Err(invalid(
            "Resource cannot be deleted as it is currently protected against deletion. Disable deletion protection first.",
        ));
    }
    if table.describes_until_active.get() > 0 {
        return Err(being_created(table));
    }
    if table.index_describes_until_active > 0 {
        // Also once the table is ACTIVE again and the index backfills (measured in eu-north-1 on
        // 2026-12-23, round 4, del-index-creating and del-index-backfilling).
        return Err(ServiceError::new(
            "ResourceInUseException",
            "Attempt to change a resource which is still in use: Cannot delete table while indexes are being created, updated, or deleted.",
        )
        .into());
    }
    let description = table.describe(TableStatus::Deleting);
    state.tables.remove(table_name);
    Ok(description)
}

/// The on-demand limits after an `UpdateTable`: one that it does not name stays, and -1 removes one.
/// A removed limit is described as -1 beside the other, and without either there are none
/// (measured in eu-north-1 on 2026-12-23, round 8, limits-*).
fn changed_limits(old: Option<OnDemandThroughput>, new: Option<OnDemandThroughput>) -> Option<OnDemandThroughput> {
    let limit = |of: fn(OnDemandThroughput) -> Option<i64>| new.and_then(of).or_else(|| old.and_then(of));
    let limits = OnDemandThroughput {
        max_read_request_units: limit(|limits| limits.max_read_request_units),
        max_write_request_units: limit(|limits| limits.max_write_request_units),
    };
    let set = |limit: Option<i64>| limit.is_some_and(|limit| limit != -1);
    (set(limits.max_read_request_units) || set(limits.max_write_request_units)).then_some(limits)
}

/// `UpdateTable`.
pub fn update_table(state: &mut State, input: UpdateTableInput) -> Result<TableDescription> {
    let table = state.tables.get_mut(&input.table_name).ok_or_else(|| not_found(&input.table_name))?;
    if table.describes_until_active.get() > 0 {
        return Err(being_created(table));
    }
    let nothing = input.billing_mode.is_none()
        && input.provisioned_throughput.is_none()
        && input.on_demand_throughput.is_none()
        && input.global_secondary_index_updates.is_empty()
        && input.stream_specification.is_none()
        && input.sse_specification.is_none()
        && input.table_class.is_none()
        && input.deletion_protection_enabled.is_none();
    if nothing {
        return Err(invalid(
            "At least one of ProvisionedThroughput, BillingMode, UpdateStreamEnabled, GlobalSecondaryIndexUpdates, SSESpecification, TableClass or DeletionProtectionEnabled is required",
        ));
    }
    let index_operations = input
        .global_secondary_index_updates
        .iter()
        .filter(|update| {
            matches!(update, GlobalSecondaryIndexUpdate::Create(_) | GlobalSecondaryIndexUpdate::Delete { .. })
        })
        .count();
    let index_being_created = table.indexes.iter().find(|index| index.status == IndexStatus::Creating);
    // The index being created can be deleted, once it backfills (measured in eu-north-1 on
    // 2026-12-23, round 4, del-index-itself-creating and del-index-itself-backfilling).
    let deletes_it = index_operations == 1
        && input.global_secondary_index_updates.iter().any(|update| {
            matches!(update, GlobalSecondaryIndexUpdate::Delete { index_name }
                if index_being_created.is_some_and(|index| index.name == *index_name))
        });
    if deletes_it && allocating_index(table) {
        return Err(ServiceError::new(
            "ResourceInUseException",
            format!(
                "Attempt to change a resource which is still in use: Index creation is in resource allocation phase. Retry deletion during backfilling phase or when the index is active. Table: {} Index: {}",
                table.name,
                index_being_created.map_or("", |index| index.name.as_str())
            ),
        )
        .into());
    }
    if index_operations > 1 || (index_operations == 1 && index_being_created.is_some() && !deletes_it) {
        // Measured for an index added or deleted while another is being created, also once the
        // table is ACTIVE again during the other's backfill (docs/parity; round 4,
        // del-other-index-creating).
        return Err(ServiceError::new(
            "LimitExceededException",
            "Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table",
        )
        .into());
    }
    // DynamoDB applies nothing of a request it refuses: validate all of it before changing the table.
    let billing_mode = input.billing_mode.unwrap_or(table.billing_mode);
    if input.provisioned_throughput.is_some() && billing_mode != BillingMode::Provisioned {
        return Err(parameter_error(
            "Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST",
        ));
    }
    let provisioned_throughput = match billing_mode {
        BillingMode::PayPerRequest => None,
        BillingMode::Provisioned => input.provisioned_throughput.or(table.provisioned_throughput),
    };
    if billing_mode == BillingMode::Provisioned && provisioned_throughput.is_none() {
        return Err(parameter_error(
            "ReadCapacityUnits and WriteCapacityUnits must both be specified when BillingMode is PROVISIONED",
        ));
    }
    // Global indexes have capacity of their own on a provisioned table, and none on an on-demand
    // one (measured, docs/parity).
    let updated_capacity = |name: &str| {
        input.global_secondary_index_updates.iter().any(|update| {
            matches!(update, GlobalSecondaryIndexUpdate::Update { index_name, provisioned_throughput: Some(_), .. }
                if index_name == name)
        })
    };
    if billing_mode == BillingMode::Provisioned
        && table.billing_mode == BillingMode::PayPerRequest
        && let Some(index) = table.indexes.iter().find(|index| index.global && !updated_capacity(&index.name))
    {
        return Err(parameter_error(format!("ProvisionedThroughput must be specified for index: {}", index.name)));
    }
    for update in &input.global_secondary_index_updates {
        match update {
            GlobalSecondaryIndexUpdate::Create(global)
                if billing_mode == BillingMode::Provisioned && global.provisioned_throughput.is_none() =>
            {
                return Err(parameter_error(format!(
                    "Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: {}",
                    global.index_name
                )));
            }
            GlobalSecondaryIndexUpdate::Update { index_name, provisioned_throughput: Some(_), .. }
                if billing_mode == BillingMode::PayPerRequest =>
            {
                return Err(parameter_error(format!(
                    "The only Updates for index: {index_name} when TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput"
                )));
            }
            _ => {}
        }
    }
    let index_not_found = |index_name: &str| -> Error {
        ServiceError::resource_not_found(format!("Requested resource not found: Index: {index_name} not found")).into()
    };
    // The index to create, with the attribute definitions it adds (at most one, checked above).
    let mut created: Option<(Index, Vec<AttributeDefinition>)> = None;
    for update in &input.global_secondary_index_updates {
        match update {
            GlobalSecondaryIndexUpdate::Create(global) => {
                check_name(&global.index_name, "indexName")?;
                check_projection(&global.projection)?;
                if table.indexes.iter().any(|index| index.name == global.index_name) {
                    return Err(parameter_error(format!(
                        "Attempting to create an index which already exists: {}",
                        global.index_name
                    )));
                }
                if table.indexes.iter().filter(|index| index.global).count() >= 20 {
                    return Err(parameter_error("GlobalSecondaryIndex count exceeds the per-table limit of 20"));
                }
                let mut definitions = table.attribute_definitions.clone();
                for definition in &input.attribute_definitions {
                    match definitions.iter().find(|existing| existing.name == definition.name) {
                        Some(existing) if existing.attribute_type != definition.attribute_type => {
                            return Err(parameter_error(format!(
                                "Cannot change the type of attribute {} from {} to {}",
                                definition.name,
                                existing.attribute_type.as_str(),
                                definition.attribute_type.as_str()
                            )));
                        }
                        Some(_) => {}
                        None => definitions.push(definition.clone()),
                    }
                }
                let key = KeyInfo::new(&global.key_schema, &definitions)?;
                let index = Index {
                    name: global.index_name.clone(),
                    global: true,
                    key,
                    projection: global.projection.clone(),
                    entries: BTreeSet::new(),
                    size_bytes: 0,
                    status: IndexStatus::Creating,
                    provisioned_throughput: global.provisioned_throughput,
                    on_demand_throughput: global.on_demand_throughput,
                };
                created = Some((index, definitions));
            }
            GlobalSecondaryIndexUpdate::Update { index_name, .. }
            | GlobalSecondaryIndexUpdate::Delete { index_name } => {
                if !table.indexes.iter().any(|index| index.global && index.name == *index_name) {
                    return Err(index_not_found(index_name));
                }
            }
        }
    }
    if let Some(stream) = &input.stream_specification {
        let currently = table.stream_specification.is_some_and(|current| current.enabled);
        if stream.enabled && currently {
            return Err(invalid(format!("Table already has an enabled stream: {}", table.arn)));
        }
        if stream.enabled && stream.view_type.is_none() {
            return Err(parameter_error("StreamViewType is required when StreamEnabled is true"));
        }
    }
    // Apply it.
    if billing_mode == BillingMode::PayPerRequest && table.billing_mode == BillingMode::Provisioned {
        for index in &mut table.indexes {
            index.provisioned_throughput = None; // DynamoDB reports 0/0 from then on
        }
    }
    table.billing_mode = billing_mode;
    table.provisioned_throughput = provisioned_throughput;
    if input.on_demand_throughput.is_some() {
        table.on_demand_throughput = changed_limits(table.on_demand_throughput, input.on_demand_throughput);
    }
    for update in input.global_secondary_index_updates {
        match update {
            GlobalSecondaryIndexUpdate::Create(_) => {
                let Some((mut index, definitions)) = created.take() else { continue };
                // Backfill: items whose index key attributes have the wrong type are not indexed.
                for (stored, item) in &table.items {
                    if index.check_item(item, false).is_ok() {
                        index.insert(item, stored, &table.key);
                    }
                }
                table.indexes.push(index);
                table.index_describes_until_active = INDEX_CREATING_DESCRIBES;
                table.attribute_definitions = definitions;
                table.retain_used_definitions();
            }
            GlobalSecondaryIndexUpdate::Update { index_name, provisioned_throughput, on_demand_throughput } => {
                if let Some(index) = table.indexes.iter_mut().find(|index| index.global && index.name == index_name) {
                    if provisioned_throughput.is_some() {
                        index.provisioned_throughput = provisioned_throughput;
                    }
                    if on_demand_throughput.is_some() {
                        index.on_demand_throughput = changed_limits(index.on_demand_throughput, on_demand_throughput);
                    }
                }
            }
            GlobalSecondaryIndexUpdate::Delete { index_name } => {
                table.indexes.retain(|index| !(index.global && index.name == index_name));
                if deletes_it {
                    table.index_describes_until_active = 0;
                }
                table.retain_used_definitions();
            }
        }
    }
    if let Some(stream) = input.stream_specification {
        table.stream_label = stream.enabled.then(|| stream_label(state.clock.now()));
        table.stream_specification = Some(stream);
    }
    if let Some(sse) = input.sse_specification {
        table.sse = sse_description(Some(&sse));
    }
    if let Some(class) = input.table_class {
        table.table_class = Some(class);
    }
    if let Some(protection) = input.deletion_protection_enabled {
        table.deletion_protection = protection;
    }
    Ok(table.describe(TableStatus::Updating))
}

/// `ListTables`.
pub fn list_tables(state: &State, input: &ListTablesInput) -> Result<ListTablesOutput> {
    let limit = input.limit.unwrap_or(100);
    if !(1..=100).contains(&limit) {
        return Err(invalid(format!(
            "1 validation error detected: Value '{limit}' at 'limit' failed to satisfy constraint: Member must have value less than or equal to 100 and greater than or equal to 1"
        )));
    }
    let names: Vec<&String> = state
        .tables
        .keys()
        .filter(|name| input.exclusive_start_table_name.as_ref().is_none_or(|start| *name > start))
        .collect();
    let page: Vec<String> = names.iter().take(limit as usize).map(|name| (*name).clone()).collect();
    let last = (names.len() > page.len()).then(|| page.last().cloned()).flatten();
    Ok(ListTablesOutput { table_names: page, last_evaluated_table_name: last })
}

/// `UpdateTimeToLive`.
pub fn update_time_to_live(state: &mut State, input: &UpdateTimeToLiveInput) -> Result<TimeToLiveDescription> {
    let table = state.tables.get_mut(&input.table_name).ok_or_else(|| not_found(&input.table_name))?;
    if table.describes_until_active.get() > 0 {
        // DynamoDB answers as if the table did not exist yet (measured, docs/parity).
        return Err(not_found(&input.table_name));
    }
    if input.attribute_name.is_empty() {
        return Err(invalid("TimeToLiveSpecification AttributeName must not be empty"));
    }
    match (&table.ttl_attribute, input.enabled) {
        (Some(_), true) => return Err(invalid("TimeToLive is already enabled")),
        (None, false) => return Err(invalid("TimeToLive is already disabled")),
        _ => {}
    }
    let current = state.clock.now();
    if table.ttl_changed_at.is_some_and(|changed| current - changed < TTL_CHANGE_INTERVAL) {
        // DynamoDB allows one change an hour (API reference); its message, as MiniStack 1.6.1 has it.
        return Err(invalid("Time to live has been modified multiple times within a fixed interval"));
    }
    table.ttl_changed_at = Some(current);
    table.ttl_attribute = input.enabled.then(|| input.attribute_name.clone());
    Ok(TimeToLiveDescription {
        status: if input.enabled { TimeToLiveStatus::Enabled } else { TimeToLiveStatus::Disabled },
        attribute_name: Some(input.attribute_name.clone()),
    })
}

/// `DescribeTimeToLive`.
pub fn describe_time_to_live(state: &State, table_name: &str) -> Result<TimeToLiveDescription> {
    let table = state.tables.get(table_name).ok_or_else(|| not_found(table_name))?;
    if table.describes_until_active.get() > 0 {
        // Measured through dynamoxy's probe in eu-north-1 on 2026-10-31 (docs/parity).
        return Err(invalid(
            "Cannot describe time to live while table is in CREATING state: Current table state is CREATING",
        ));
    }
    Ok(match &table.ttl_attribute {
        Some(attribute) => {
            TimeToLiveDescription { status: TimeToLiveStatus::Enabled, attribute_name: Some(attribute.clone()) }
        }
        None => TimeToLiveDescription { status: TimeToLiveStatus::Disabled, attribute_name: None },
    })
}

fn table_by_arn<'a>(state: &'a mut State, arn: &str) -> Result<&'a mut Table> {
    state.tables.values_mut().find(|table| table.arn == arn).ok_or_else(|| {
        ServiceError::resource_not_found(format!("Requested resource not found: ResourceArn: {arn} not found")).into()
    })
}

/// Refuses a tag that DynamoDB does (measured in eu-north-1 on 2026-12-25, `docs/parity`, run 6,
/// `tag_*`): a key that is empty, over 128 characters or of others than letters, digits, spaces and
/// `_.:/=+-@`, one with the reserved prefix `aws:`, and a value over 256 characters. An empty value it takes.
/// The tags a table is created with are held to the same rules, which was not asked.
fn check_tags(tags: &BTreeMap<String, String>) -> Result<()> {
    for (key, value) in tags {
        if key.get(..4).is_some_and(|prefix| prefix.eq_ignore_ascii_case("aws:")) {
            return Err(invalid(format!("Tag Key cannot be prefixed with aws:, Key: {key}")));
        }
        let taken = |c: char| c.is_alphanumeric() || c.is_whitespace() || "_.:/=+-@".contains(c);
        if key.is_empty() || key.chars().count() > 128 || !key.chars().all(taken) {
            return Err(invalid(format!("The Tag Key provided is invalid, Key: {key}")));
        }
        if value.chars().count() > 256 {
            return Err(invalid(format!("The Tag Value provided is invalid, Value: {value}")));
        }
    }
    Ok(())
}

/// `TagResource`.
pub fn tag_resource(state: &mut State, arn: &str, tags: BTreeMap<String, String>) -> Result<()> {
    if tags.is_empty() {
        return Err(invalid("Atleast one Tag needs to be provided as Input."));
    }
    check_tags(&tags)?;
    let table = table_by_arn(state, arn)?;
    // A refused request adds none of its tags.
    let added = tags.keys().filter(|key| !table.tags.contains_key(*key)).count();
    if table.tags.len() + added > 50 {
        return Err(Error::from(ServiceError::new(
            "LimitExceededException",
            "Too many tags: a resource can have at most 50",
        )));
    }
    table.tags.extend(tags);
    Ok(())
}

/// `UntagResource`.
pub fn untag_resource(state: &mut State, arn: &str, keys: &[String]) -> Result<()> {
    let table = table_by_arn(state, arn)?;
    for key in keys {
        table.tags.remove(key);
    }
    Ok(())
}

/// `ListTagsOfResource`.
pub fn list_tags(state: &mut State, arn: &str) -> Result<ListTagsOutput> {
    let table = table_by_arn(state, arn)?;
    Ok(ListTagsOutput { tags: table.tags.clone(), next_token: None })
}

fn continuous_backups(table: &Table, current: f64) -> ContinuousBackupsDescription {
    ContinuousBackupsDescription {
        continuous_backups_status: ContinuousBackupsStatus::Enabled,
        point_in_time_recovery_status: if table.pitr.is_some() {
            ContinuousBackupsStatus::Enabled
        } else {
            ContinuousBackupsStatus::Disabled
        },
        recovery_period_in_days: table.pitr.as_ref().map(|pitr| pitr.days),
        earliest_restorable_date_time: table.pitr.as_ref().map(|pitr| pitr.earliest(current)),
        latest_restorable_date_time: table.pitr.as_ref().map(|pitr| pitr.latest(current)),
    }
}

/// `DescribeContinuousBackups`.
pub fn describe_continuous_backups(state: &State, table_name: &str) -> Result<ContinuousBackupsDescription> {
    let table = state.tables.get(table_name).ok_or_else(|| {
        Error::from(ServiceError::new("TableNotFoundException", format!("Table not found: {table_name}")))
    })?;
    Ok(continuous_backups(table, state.clock.now()))
}

/// `UpdateContinuousBackups`.
pub fn update_continuous_backups(
    state: &mut State,
    table_name: &str,
    enabled: bool,
    recovery_period_in_days: Option<i64>,
) -> Result<ContinuousBackupsDescription> {
    let current = state.clock.now();
    let table = state.tables.get_mut(table_name).ok_or_else(|| {
        Error::from(ServiceError::new("TableNotFoundException", format!("Table not found: {table_name}")))
    })?;
    if let Some(days) = recovery_period_in_days
        && !(1..=35).contains(&days)
    {
        return Err(invalid(format!(
            "1 validation error detected: Value '{days}' at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy constraint: Member must have value between 1 and 35"
        )));
    }
    let days = recovery_period_in_days.unwrap_or(35);
    match (&mut table.pitr, enabled) {
        // Enabled again: a new period, the history kept.
        (Some(pitr), true) => pitr.days = days,
        (None, true) => table.pitr = Some(Pitr::new(days, current, table.items.clone())),
        (_, false) => table.pitr = None,
    }
    Ok(continuous_backups(table, current))
}

fn backup_description(backup: &Backup) -> BackupDescription {
    let source = backup.table.describe(TableStatus::Active);
    BackupDescription {
        details: backup.details.clone(),
        table_name: backup.table.name.clone(),
        table_arn: Some(backup.table.arn.clone()),
        table_id: Some(backup.table.id.clone()),
        key_schema: Some(backup.table.key.schema()),
        item_count: Some(backup.table.items.len() as i64),
        billing_mode: Some(source.billing_mode),
        global_secondary_indexes: source
            .global_secondary_indexes
            .into_iter()
            .map(|index| GlobalSecondaryIndex {
                index_name: index.index_name,
                key_schema: index.key_schema,
                projection: index.projection,
                provisioned_throughput: index.provisioned_throughput,
                on_demand_throughput: index.on_demand_throughput,
            })
            .collect(),
    }
}

/// `CreateBackup`.
pub fn create_backup(state: &mut State, table_name: &str, backup_name: &str) -> Result<BackupDetails> {
    check_name(backup_name, "backupName")?;
    let table = state.tables.get(table_name).ok_or_else(|| {
        Error::from(ServiceError::new("TableNotFoundException", format!("Table not found: {table_name}")))
    })?;
    let created = state.clock.now();
    let details = BackupDetails {
        backup_arn: format!("{}/backup/{:013}-{}", table.arn, (created * 1000.0) as i64, random_hex(8)),
        backup_name: backup_name.to_owned(),
        backup_size_bytes: Some(table.describe(TableStatus::Active).table_size_bytes),
        backup_status: BackupStatus::Available,
        backup_type: BackupType::User,
        backup_creation_date_time: created,
        backup_expiry_date_time: None,
    };
    let mut table = table.clone();
    table.pitr = None; // a backup holds the items, not their history
    let backup = Backup { details: details.clone(), table };
    state.backups.insert(details.backup_arn.clone(), backup);
    Ok(details)
}

fn backup_not_found(arn: &str) -> Error {
    ServiceError::new("BackupNotFoundException", format!("Backup not found: {arn}")).into()
}

/// `DescribeBackup`.
pub fn describe_backup(state: &State, arn: &str) -> Result<BackupDescription> {
    state.backups.get(arn).map(backup_description).ok_or_else(|| backup_not_found(arn))
}

/// `DeleteBackup`.
pub fn delete_backup(state: &mut State, arn: &str) -> Result<BackupDescription> {
    let mut backup = state.backups.remove(arn).ok_or_else(|| backup_not_found(arn))?;
    backup.details.backup_status = BackupStatus::Deleted;
    Ok(backup_description(&backup))
}

/// `ListBackups`.
pub fn list_backups(state: &State, input: &ListBackupsInput) -> Result<ListBackupsOutput> {
    let matching: Vec<&Backup> = state
        .backups
        .values()
        .filter(|backup| input.table_name.as_ref().is_none_or(|name| &backup.table.name == name))
        .filter(|backup| match input.backup_type {
            None | Some(BackupTypeFilter::All) => true,
            Some(BackupTypeFilter::User) => backup.details.backup_type == BackupType::User,
            Some(BackupTypeFilter::System) => backup.details.backup_type == BackupType::System,
            Some(BackupTypeFilter::AwsBackup) => backup.details.backup_type == BackupType::AwsBackup,
        })
        .filter(|backup| {
            input.time_range_lower_bound.is_none_or(|lower| backup.details.backup_creation_date_time >= lower)
        })
        .filter(|backup| {
            input.time_range_upper_bound.is_none_or(|upper| backup.details.backup_creation_date_time < upper)
        })
        .filter(|backup| {
            input.exclusive_start_backup_arn.as_ref().is_none_or(|start| &backup.details.backup_arn > start)
        })
        .collect();
    let limit = input.limit.unwrap_or(100).max(1) as usize;
    let page: Vec<&Backup> = matching.iter().take(limit).copied().collect();
    Ok(ListBackupsOutput {
        last_evaluated_backup_arn: (matching.len() > page.len())
            .then(|| page.last().map(|backup| backup.details.backup_arn.clone()))
            .flatten(),
        backups: page
            .into_iter()
            .map(|backup| crate::types::BackupSummary {
                details: backup.details.clone(),
                table_name: backup.table.name.clone(),
                table_arn: Some(backup.table.arn.clone()),
            })
            .collect(),
    })
}

/// Refuses to restore as provisioned a table that has no capacity to take over, and none given for it
/// or for each of its global indexes (measured in eu-north-1 on 2026-12-25, `docs/parity`, run 6,
/// `restore_provisioned`: an on-demand table; one that was provisioned was not asked).
fn check_restored_capacity(source: &Table, overrides: &RestoreOverrides) -> Result<()> {
    const MISSING: &str =
        "Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED";
    if overrides.billing_mode.unwrap_or(source.billing_mode) != BillingMode::Provisioned {
        return Ok(());
    }
    if overrides.provisioned_throughput.is_none() && source.provisioned_throughput.is_none() {
        return Err(invalid(MISSING));
    }
    let without = source.indexes.iter().find(|index| index.global && index.provisioned_throughput.is_none());
    without.map_or(Ok(()), |index| Err(invalid(format!("{MISSING} for index {}", index.name))))
}

/// Leaves `table` with the global indexes that a restore names, and the capacity it gives them.
///
/// They must be the source's ("The indexes provided should match existing secondary indexes. You can
/// choose to exclude some or all of the indexes at the time of restore", API reference); how DynamoDB
/// words the refusal of another was not asked.
fn override_indexes(table: &mut Table, named: Vec<GlobalSecondaryIndex>) -> Result<()> {
    let same_projection = |one: &Projection, other: &Projection| {
        let attributes =
            |projection: &Projection| projection.non_key_attributes.iter().cloned().collect::<BTreeSet<_>>();
        one.projection_type == other.projection_type && attributes(one) == attributes(other)
    };
    for given in &named {
        let index = table.indexes.iter_mut().find(|index| {
            index.global
                && index.name == given.index_name
                && index.key.schema() == given.key_schema
                && same_projection(&index.projection, &given.projection)
        });
        let Some(index) = index else {
            return Err(invalid(format!(
                "GlobalSecondaryIndexOverride does not match an index of the source table: {}",
                given.index_name
            )));
        };
        index.provisioned_throughput = given.provisioned_throughput;
        index.on_demand_throughput = given.on_demand_throughput;
    }
    table.indexes.retain(|index| !index.global || named.iter().any(|given| given.index_name == index.name));
    table.retain_used_definitions();
    Ok(())
}

fn restore(
    state: &mut State,
    mut source: Table,
    target_name: &str,
    mut overrides: RestoreOverrides,
) -> Result<TableDescription> {
    check_name(target_name, "targetTableName")?;
    if state.tables.contains_key(target_name) {
        return Err(
            ServiceError::new("TableAlreadyExistsException", format!("Table already exists: {target_name}")).into()
        );
    }
    if let Some(named) = overrides.global_secondary_indexes.take() {
        override_indexes(&mut source, named)?;
    }
    check_restored_capacity(&source, &overrides)?;
    let mut table = source;
    table.name = target_name.to_owned();
    table.arn = format!("arn:aws:dynamodb:{}:{}:table/{target_name}", state.region, state.account_id);
    table.id = format!("{}-{}-{}-{}-{}", random_hex(8), random_hex(4), random_hex(4), random_hex(4), random_hex(12));
    table.created = state.clock.now();
    table.tags = BTreeMap::new();
    table.ttl_attribute = None;
    table.ttl_changed_at = None;
    table.pitr = None;
    table.stream_specification = None;
    table.stream_label = None;
    table.deletion_protection = false;
    // The restored table's global indexes (also one the source was still creating) become ACTIVE
    // with it, like a created table's: `describe` reports them CREATING until then.
    table.describes_until_active = Cell::new(CREATING_DESCRIBES);
    table.index_describes_until_active = 0;
    for index in &mut table.indexes {
        index.status = IndexStatus::Active;
    }
    if let Some(mode) = overrides.billing_mode {
        table.billing_mode = mode;
    }
    if overrides.provisioned_throughput.is_some() {
        table.provisioned_throughput = overrides.provisioned_throughput;
    }
    if table.billing_mode == BillingMode::PayPerRequest {
        // As for `update_table`: an on-demand table has no capacity, nor have its indexes.
        table.provisioned_throughput = None;
        for index in &mut table.indexes {
            index.provisioned_throughput = None;
        }
    }
    if let Some(sse) = overrides.sse_specification {
        table.sse = sse_description(Some(&sse));
    }
    let description = table.describe(TableStatus::Creating);
    state.tables.insert(target_name.to_owned(), table);
    Ok(description)
}

/// `RestoreTableFromBackup`.
pub fn restore_table_from_backup(state: &mut State, input: RestoreTableFromBackupInput) -> Result<TableDescription> {
    let backup = state.backups.get(&input.backup_arn).ok_or_else(|| backup_not_found(&input.backup_arn))?;
    let source = backup.table.clone();
    restore(state, source, &input.target_table_name, input.overrides)
}

/// `RestoreTableToPointInTime`: the items as they were at the requested time, which must lie
/// between the earliest restorable time and the current one. The latest restorable time is five
/// minutes behind, and without a time the writes since are not restored, but DynamoDB takes any
/// time up to the current one (measured in eu-north-1 on 2026-12-23: round 4, pitr-now, 20 s after
/// recovery was enabled; round 8, pitr8-now, seven minutes after). Its message still names the
/// latest restorable time (pitr8-future).
pub fn restore_table_to_point_in_time(
    state: &mut State,
    input: RestoreTableToPointInTimeInput,
) -> Result<TableDescription> {
    let source = state.tables.get(&input.source_table_name).ok_or_else(|| {
        Error::from(ServiceError::new(
            "TableNotFoundException",
            format!("Table not found: {}", input.source_table_name),
        ))
    })?;
    let Some(pitr) = &source.pitr else {
        return Err(ServiceError::new(
            "PointInTimeRecoveryUnavailableException",
            format!("Point in time recovery is not enabled for table '{}'", input.source_table_name),
        )
        .into());
    };
    if !input.use_latest_restorable_time && input.restore_date_time.is_none() {
        return Err(invalid("Either RestoreDateTime or UseLatestRestorableTime must be specified"));
    }
    let current = state.clock.now();
    let (earliest, latest) = (pitr.earliest(current), pitr.latest(current));
    let at = match input.restore_date_time {
        Some(at) if !input.use_latest_restorable_time => at,
        _ => latest,
    };
    if at < earliest || at > current {
        return Err(ServiceError::new(
            "InvalidRestoreTimeException",
            format!(
                "RestoreDateTime '{}' must be within EarliestRestorableDateTime '{}' and LatestRestorableDateTime '{}' for table '{}'",
                iso(at),
                iso(earliest),
                iso(latest),
                input.source_table_name
            ),
        )
        .into());
    }
    let items = pitr.items_at(at);
    let mut source = source.clone();
    source.pitr = None;
    source.clear_items();
    for (key, item) in items {
        source.write(&key, Some(item), current);
    }
    restore(state, source, &input.target_table_name, input.overrides)
}

/// `at` (seconds since the Unix epoch) in ISO 8601, as DynamoDB writes times in messages.
fn iso(at: f64) -> String {
    use aws_sdk_dynamodb::primitives::{DateTime, DateTimeFormat};
    DateTime::from_secs_f64(at).fmt(DateTimeFormat::DateTime).unwrap_or_else(|_| at.to_string())
}
