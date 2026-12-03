mod signal;

use super::{
    ArchivedFile, Artifact, SealError, Selection, LEGACY_SEAL_SCHEMA_VERSION, SEAL_SCHEMA_VERSION,
};
use parquet::basic::{Compression, ZstdLevel};
use parquet::data_type::{ByteArray, ByteArrayType, DataType, Int32Type, Int64Type};
use parquet::file::properties::WriterProperties;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::{SerializedFileWriter, SerializedRowGroupWriter};
use parquet::record::{Row, RowAccessor};
use parquet::schema::{
    parser::parse_message_type,
    types::{ColumnPath, Type},
};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::Value;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

const ROW_GROUP_ROWS: usize = 4096;
const COMMON_COLUMNS: &str = "
  REQUIRED INT64 sequence;
  REQUIRED BINARY app_id (UTF8);
  REQUIRED BINARY signal (UTF8);
  REQUIRED INT64 received_at_unix_ms (TIMESTAMP(MILLIS,true));
  OPTIONAL BINARY app_version (UTF8);
  OPTIONAL BINARY sdk_version (UTF8);
  OPTIONAL BINARY platform (UTF8);
  OPTIONAL INT32 schema_version (INTEGER(32,false));
  OPTIONAL INT64 occurred_at_unix_nano (INTEGER(64,false));
  OPTIONAL BINARY category (UTF8);
  OPTIONAL BINARY event_type (UTF8);
  OPTIONAL INT32 severity_number (INTEGER(8,false));
  OPTIONAL BINARY event_id (UTF8);
  REQUIRED BINARY payload_json (UTF8);
";

#[derive(Deserialize)]
struct Common {
    app_version: Option<String>,
    sdk_version: Option<String>,
    platform: Option<String>,
    schema_version: Option<u32>,
    occurred_at_unix_nano: Option<u64>,
    category: Option<String>,
    event_type: Option<String>,
    severity_number: Option<u8>,
    event_id: Option<String>,
    metric: Option<Value>,
    span: Option<Value>,
}

struct ArchiveRow {
    sequence: i64,
    received: i64,
    common: Common,
    signal: signal::Projection,
    payload: ByteArray,
}

pub(super) fn write(
    connection: &Connection,
    file: File,
    selection: &Selection,
) -> Result<(), SealError> {
    let mut writer = file_writer(file, selection.writer_version)?;
    let sql = format!(
        "SELECT sequence, received_at_unix_ms, payload FROM ingestion_journal
         WHERE {} ORDER BY sequence",
        selection.range_predicate(),
    );
    let mut statement = connection.prepare_cached(&sql)?;
    let mut rows = statement.query(selection.range_params())?;
    let mut group = Vec::new();
    let mut row_count = 0;
    while let Some(row) = rows.next()? {
        let payload: String = row.get(2)?;
        group.push(ArchiveRow::from_payload(
            row.get(0)?,
            row.get(1)?,
            payload,
            &selection.signal,
        )?);
        row_count += 1;
        if group.len() == ROW_GROUP_ROWS {
            write_row_group(
                &mut writer,
                &selection.app_id,
                &selection.signal,
                &group,
                selection.writer_version,
            )?;
            group.clear();
        }
    }
    if row_count != selection.rows {
        return Err(SealError::InconsistentState);
    }
    if !group.is_empty() {
        write_row_group(
            &mut writer,
            &selection.app_id,
            &selection.signal,
            &group,
            selection.writer_version,
        )?;
    }
    writer.close()?;
    Ok(())
}

impl ArchiveRow {
    fn from_payload(
        sequence: i64,
        received: i64,
        payload: String,
        signal: &str,
    ) -> Result<Self, SealError> {
        let mut common: Common =
            serde_json::from_str(&payload).map_err(|_| SealError::InvalidPayload)?;
        let signal =
            signal::Projection::from_normalized(signal, common.metric.take(), common.span.take());
        Ok(Self {
            sequence,
            received,
            common,
            signal,
            payload: ByteArray::from(payload.into_bytes()),
        })
    }

    fn from_parquet(row: Row, app_id: &str, signal: &str) -> Result<Self, SealError> {
        if row.get_string(1)? != app_id || row.get_string(2)? != signal {
            return Err(SealError::InconsistentState);
        }
        Self::from_payload(
            row.get_long(0)?,
            row.get_timestamp_millis(3)?,
            row.get_string(13)?.clone(),
            signal,
        )
    }
}

fn schema(writer_version: i64) -> Result<Type, SealError> {
    let columns = match writer_version {
        LEGACY_SEAL_SCHEMA_VERSION => "",
        SEAL_SCHEMA_VERSION => signal::COLUMNS,
        _ => return Err(SealError::InconsistentState),
    };
    Ok(parse_message_type(&format!(
        "message telemetry_v{writer_version} {{{COMMON_COLUMNS}{columns}}}",
    ))?)
}

fn file_writer(file: File, writer_version: i64) -> Result<SerializedFileWriter<File>, SealError> {
    let schema = Arc::new(schema(writer_version)?);
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .set_column_dictionary_enabled(ColumnPath::from("payload_json"), false)
        .build();
    Ok(SerializedFileWriter::new(
        file,
        schema,
        Arc::new(properties),
    )?)
}

pub(super) fn write_compaction(
    output: File,
    inputs: [File; 2],
    first: &ArchivedFile,
    second: &ArchivedFile,
    writer_version: i64,
) -> Result<(), SealError> {
    let [first_file, second_file] = inputs;
    let first_reader = SerializedFileReader::new(first_file)?;
    let second_reader = SerializedFileReader::new(second_file)?;
    let mut streams = [
        first_reader.get_row_iter(None)?,
        second_reader.get_row_iter(None)?,
    ];
    let mut upcoming = [
        next_input(&mut streams[0], first)?,
        next_input(&mut streams[1], second)?,
    ];
    let mut writer = file_writer(output, writer_version)?;
    let mut group = Vec::new();
    let mut previous = None;
    let mut copied = [0i64; 2];
    loop {
        let index = match (&upcoming[0], &upcoming[1]) {
            (None, None) => break,
            (Some(_), None) => 0,
            (None, Some(_)) => 1,
            (Some(a), Some(b)) => usize::from(a.sequence > b.sequence),
        };
        let row = upcoming[index].take().ok_or(SealError::InconsistentState)?;
        if previous.is_some_and(|sequence| row.sequence <= sequence) {
            return Err(SealError::InconsistentState);
        }
        previous = Some(row.sequence);
        copied[index] += 1;
        group.push(row);
        upcoming[index] = next_input(&mut streams[index], [first, second][index])?;
        if group.len() == ROW_GROUP_ROWS {
            write_row_group(
                &mut writer,
                &first.app_id,
                &first.signal,
                &group,
                writer_version,
            )?;
            group.clear();
        }
    }
    if copied != [first.row_count, second.row_count] {
        return Err(SealError::InconsistentState);
    }
    if !group.is_empty() {
        write_row_group(
            &mut writer,
            &first.app_id,
            &first.signal,
            &group,
            writer_version,
        )?;
    }
    writer.close()?;
    Ok(())
}

fn next_input(
    stream: &mut impl Iterator<Item = parquet::errors::Result<Row>>,
    file: &ArchivedFile,
) -> Result<Option<ArchiveRow>, SealError> {
    stream
        .next()
        .transpose()?
        .map(|row| ArchiveRow::from_parquet(row, &file.app_id, &file.signal))
        .transpose()
}

fn write_row_group(
    writer: &mut SerializedFileWriter<File>,
    app_id: &str,
    signal: &str,
    rows: &[ArchiveRow],
    writer_version: i64,
) -> Result<(), SealError> {
    let mut group = writer.next_row_group()?;
    column::<Int64Type>(
        &mut group,
        rows.iter().map(|row| row.sequence).collect(),
        None,
    )?;
    column::<ByteArrayType>(&mut group, vec![ByteArray::from(app_id); rows.len()], None)?;
    column::<ByteArrayType>(&mut group, vec![ByteArray::from(signal); rows.len()], None)?;
    column::<Int64Type>(
        &mut group,
        rows.iter().map(|row| row.received).collect(),
        None,
    )?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| {
        string_value(&row.common.app_version)
    })?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| {
        string_value(&row.common.sdk_version)
    })?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| string_value(&row.common.platform))?;
    optional_column::<Int32Type>(&mut group, rows, |row| {
        row.common.schema_version.map(|value| value as i32)
    })?;
    optional_column::<Int64Type>(&mut group, rows, |row| {
        row.common.occurred_at_unix_nano.map(|value| value as i64)
    })?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| string_value(&row.common.category))?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| string_value(&row.common.event_type))?;
    optional_column::<Int32Type>(&mut group, rows, |row| {
        row.common.severity_number.map(i32::from)
    })?;
    optional_column::<ByteArrayType>(&mut group, rows, |row| string_value(&row.common.event_id))?;
    column::<ByteArrayType>(
        &mut group,
        rows.iter().map(|row| row.payload.clone()).collect(),
        None,
    )?;
    if writer_version == SEAL_SCHEMA_VERSION {
        signal::write_columns(&mut group, rows)?;
    }
    if group.next_column()?.is_some() {
        return Err(SealError::InconsistentState);
    }
    group.close()?;
    Ok(())
}

fn string_value(value: &Option<String>) -> Option<ByteArray> {
    value.as_deref().map(ByteArray::from)
}

fn optional_column<T: DataType>(
    group: &mut SerializedRowGroupWriter<'_, File>,
    rows: &[ArchiveRow],
    field: impl Fn(&ArchiveRow) -> Option<T::T>,
) -> Result<(), SealError> {
    let mut values = Vec::with_capacity(rows.len());
    let mut levels = Vec::with_capacity(rows.len());
    for row in rows {
        let value = field(row);
        levels.push(i16::from(value.is_some()));
        if let Some(value) = value {
            values.push(value);
        }
    }
    column::<T>(group, values, Some(&levels))
}

fn column<T: DataType>(
    group: &mut SerializedRowGroupWriter<'_, File>,
    values: Vec<T::T>,
    levels: Option<&[i16]>,
) -> Result<(), SealError> {
    let mut writer = group.next_column()?.ok_or(SealError::InconsistentState)?;
    writer.typed::<T>().write_batch(&values, levels, None)?;
    writer.close()?;
    Ok(())
}

pub(super) fn validate(file: &Path, rows: i64) -> Result<Artifact, SealError> {
    validate_schema(file, rows, None)
}

pub(super) fn validate_version(
    file: &Path,
    rows: i64,
    writer_version: i64,
) -> Result<Artifact, SealError> {
    validate_schema(file, rows, Some(writer_version))
}

fn validate_schema(
    file: &Path,
    rows: i64,
    expected_version: Option<i64>,
) -> Result<Artifact, SealError> {
    let stored = File::open(file)?;
    let size = stored.metadata()?.len();
    let reader = SerializedFileReader::new(stored)?;
    let metadata = reader.metadata().file_metadata();
    let actual_version = match metadata.schema().name() {
        "telemetry_v1" => LEGACY_SEAL_SCHEMA_VERSION,
        "telemetry_v2" => SEAL_SCHEMA_VERSION,
        _ => return Err(SealError::InconsistentState),
    };
    if metadata.num_rows() != rows
        || expected_version.is_some_and(|version| version != actual_version)
        || metadata.schema() != &schema(actual_version)?
    {
        return Err(SealError::InconsistentState);
    }
    let checksum = blake3::Hasher::new()
        .update_reader(File::open(file)?)?
        .finalize()
        .to_hex()
        .to_string();
    Ok(Artifact { size, checksum })
}

#[cfg(test)]
mod tests;
