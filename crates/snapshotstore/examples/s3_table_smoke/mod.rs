use std::error::Error;
use std::sync::Arc;

use arrow::array::UInt64Array;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use snapshotstore::errors::TableError;
use snapshotstore::metadata::{BatchId, CanonicalSchemaV1, DataTypeV1, SchemaFieldV1};
use snapshotstore::storage::Storage;
use snapshotstore::table::{Table, append_batch, create_table, open_table};
use snapshotstore::verify::verify_table;

pub const CHECKS: &[&str] = &[
    "create_and_publish_table",
    "pinned_and_latest_rows",
    "replay_original_receipt",
    "reject_changed_batch_id_reuse",
    "concurrent_append_rebase",
    "verify_committed_history",
];

type CheckResult<T> = Result<T, Box<dyn Error>>;

fn schema() -> CanonicalSchemaV1 {
    CanonicalSchemaV1 {
        fields: vec![SchemaFieldV1 {
            name: "value".to_owned(),
            data_type: DataTypeV1::UInt64,
            nullable: false,
        }],
    }
}

fn batch(value: u64) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::UInt64,
            false,
        )])),
        vec![Arc::new(UInt64Array::from(vec![value]))],
    )
    .expect("fixture matches schema")
}

async fn values(table: &Table<impl Storage>) -> CheckResult<Vec<u64>> {
    let mut rows = Vec::new();
    for batch in table.read_batches().await? {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or("expected a UInt64 column")?;
        rows.extend(values.values().iter().copied());
    }
    Ok(rows)
}

pub async fn check(first: Arc<impl Storage>, second: Arc<impl Storage>) -> CheckResult<()> {
    match open_table(Arc::clone(&first)).await {
        Err(TableError::TableNotFound) => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err("expected a fresh, absent table before initialization".into()),
    }
    let empty = create_table(Arc::clone(&first), schema()).await?;
    if empty.version() != 0 || !values(&empty).await?.is_empty() {
        return Err("expected an empty version zero".into());
    }
    let first_batch = BatchId::parse("first")?;
    let second_batch = BatchId::parse("second")?;
    let one = append_batch(&empty, first_batch, &batch(10)).await?;
    let pinned = open_table(Arc::clone(&second)).await?;
    let two = append_batch(&one, second_batch.clone(), &batch(20)).await?;
    let latest = open_table(Arc::clone(&second)).await?;
    if pinned.version() != 1
        || latest.version() != 2
        || values(&pinned).await? != [10]
        || values(&latest).await? != [10, 20]
    {
        return Err("a pinned or latest snapshot had unexpected rows or version".into());
    }

    let replay = append_batch(&latest, second_batch.clone(), &batch(20)).await?;
    let mut expected_receipt = two.receipt;
    expected_receipt.replayed = true;
    if replay.receipt != expected_receipt
        || replay.version() != 2
        || values(&replay).await? != [10, 20]
    {
        return Err("replay did not return the original receipt and unchanged rows".into());
    }
    if !matches!(
        append_batch(&latest, second_batch, &batch(21)).await,
        Err(TableError::BatchIdReuse { .. })
    ) {
        return Err("changed content under the same batch ID was not rejected".into());
    }

    let left = open_table(Arc::clone(&first)).await?;
    let right = open_table(Arc::clone(&second)).await?;
    if left.commit_id() != latest.commit_id() || right.commit_id() != latest.commit_id() {
        return Err("replay or rejection changed the published HEAD".into());
    }
    let third = batch(30);
    let fourth = batch(40);
    let (left, right) = tokio::join!(
        append_batch(&left, BatchId::parse("third")?, &third),
        append_batch(&right, BatchId::parse("fourth")?, &fourth),
    );
    let left = left?.receipt.first_version;
    let right = right?.receipt.first_version;
    let expected_rows = match (left, right) {
        (3, 4) => [10, 20, 30, 40],
        (4, 3) => [10, 20, 40, 30],
        _ => {
            return Err(
                "two writers against the same base did not publish distinct versions".into(),
            );
        }
    };
    let latest = open_table(Arc::clone(&second)).await?;
    if latest.version() != 4
        || values(&latest).await? != expected_rows
        || values(&pinned).await? != [10]
    {
        return Err("concurrent publication changed a pinned read or lost committed rows".into());
    }
    let report = verify_table(first).await?;
    if report.latest_version != 4
        || report.snapshots_verified != 5
        || report.active_files_verified != 4
        || report.rows_verified != 4
        || report.committed_batches_verified != 4
    {
        return Err("committed history did not verify with four appends".into());
    }
    Ok(())
}
