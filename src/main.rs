use std::fs::File;
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;

use chrono::{DateTime, Datelike, FixedOffset, Timelike};
use quick_xml::Reader;
use quick_xml::events::Event;

use arrow::array::{ArrayRef, Float64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;

#[derive(Parser, Debug)]
#[command(
    name = "dts_parquet",
    about = "Convert XML log files to Parquet (ZSTD level 22)."
)]
struct Cli {
    /// Input XML file path
    #[arg(short, long)]
    input: PathBuf,

    /// Well name token to embed in output filename (provided from CLI)
    #[arg(short, long)]
    well: String,

    /// MultiMode vs SingleMode measurement based on the interrogator
    #[arg(short, long)]
    rec_mode: String,

    /// Output directory (default: current directory)
    #[arg(short, long, default_value = ".")]
    out_dir: PathBuf,
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let out_path = xml_log_to_parquet(&cli.input, &cli.well, &cli.rec_mode, &cli.out_dir)?;
    println!("{}", out_path.display());
    Ok(())
}

/// Reads XML, parses mnemonicList + numeric data rows, writes Parquet with ONLY curve columns.
/// Filename:
/// {wellname}_{single|multi}_{start}_{end}_{acq}.parquet
fn xml_log_to_parquet(
    xml_path: &Path,
    wellname_from_cli: &str,
    rec_mode: &str,
    out_dir: &Path,
) -> Result<PathBuf> {
    let file = File::open(xml_path).with_context(|| format!("open {:?}", xml_path))?;
    let mut reader = Reader::from_reader(BufReader::new(file));
    reader.config_mut().trim_text(true);

    let mut buf = Vec::new();

    // Metadata needed only for filename
    let mut start_dt: Option<String> = None;
    let mut end_dt: Option<String> = None;
    let mut acquisition_time: Option<String> = None;
    let mut is_double_ended: Option<String> = None;

    // logData schema + payload
    let mut mnemonic_list: Option<Vec<String>> = None;
    let mut in_logdata = false;
    let mut in_data = false;

    // Capture <data> as text; can be big but simple and robust.
    let mut data_text = String::new();

    // Track the current element name for Text decoding
    let mut current_el: Option<Vec<u8>> = None;

    loop {
        match reader.read_event_into(&mut buf) {
            Ok(Event::Start(e)) => {
                let name = e.name().as_ref().to_vec();
                current_el = Some(name.clone());

                if name.as_slice() == b"logData" {
                    in_logdata = true;
                }
                if in_logdata && name.as_slice() == b"data" {
                    in_data = true;
                }
            }
            Ok(Event::End(e)) => {
                let name = e.name().as_ref().to_vec();

                if name.as_slice() == b"logData" {
                    in_logdata = false;
                }
                if name.as_slice() == b"data" {
                    in_data = false;
                }
                current_el = None;
            }
            Ok(Event::Text(e)) => {
                let txt = e.decode()?.into_owned();
                let el = current_el.as_deref().unwrap_or(&[]);

                match el {
                    b"startDateTimeIndex" => start_dt = Some(txt),
                    b"endDateTimeIndex" => end_dt = Some(txt),
                    b"acquisitionTime" => acquisition_time = Some(txt),
                    b"isDoubleEnded" => is_double_ended = Some(txt),

                    b"mnemonicList" if in_logdata => {
                        let mnems = txt
                            .split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect::<Vec<_>>();
                        mnemonic_list = Some(mnems);
                    }

                    b"data" if in_logdata && in_data => {
                        if !data_text.is_empty() {
                            data_text.push('\n');
                        }
                        data_text.push_str(&txt);
                    }
                    _ => {}
                }
            }
            Ok(Event::CData(e)) => {
                // If producer uses <![CDATA[...]]> inside <data>
                if in_logdata && in_data {
                    let txt = e.decode()?.into_owned();
                    if !data_text.is_empty() {
                        data_text.push('\n');
                    }
                    data_text.push_str(&txt);
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => return Err(anyhow!("XML parse error: {e}")),
            _ => {}
        }
        buf.clear();
    }

    // Validate required metadata for filename
    let start_dt = start_dt.context("missing <startDateTimeIndex>")?;
    let end_dt = end_dt.context("missing <endDateTimeIndex>")?;
    let acquisition_time = acquisition_time.context("missing <customData><acquisitionTime>")?;
    let is_double_ended = is_double_ended.context("missing <customData><isDoubleEnded>")?;

    let end_mode = match is_double_ended.trim() {
        "1" => "DE", //stands for double ended
        "0" => "SE", //stands for single ended
        other => bail!("Unexpected isDoubleEnded value: {other} (expected 0 or 1)"),
    };

    let mnems = mnemonic_list.context("missing <logData><mnemonicList>")?;
    if mnems.is_empty() {
        bail!("mnemonicList is empty");
    }

    let acq_f: f64 = acquisition_time
        .trim()
        .split_once('.')
        .map(|(left, _)| left)
        .unwrap_or(acquisition_time.trim())
        .parse()
        .context("acquisitionTime is not a float")?;

    // Parse numeric rows from <data>
    // Expect one row per line; each row has len(mnems) comma-separated numbers.
    let mut columns: Vec<Vec<f64>> = vec![Vec::new(); mnems.len()];

    for line in data_text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let parts: Vec<&str> = line.split(',').map(|p| p.trim()).collect();
        if parts.len() != mnems.len() {
            bail!(
                "Row has {} fields but mnemonicList has {}. Row: {:?}",
                parts.len(),
                mnems.len(),
                line
            );
        }

        for (i, p) in parts.iter().enumerate() {
            let v: f64 = p
                .parse()
                .with_context(|| format!("Failed to parse f64 at col {} value {:?}", i, p))?;
            columns[i].push(v);
        }
    }

    let nrows = columns
        .first()
        .map(|c| c.len())
        .ok_or_else(|| anyhow!("No columns parsed"))?;
    if nrows == 0 {
        bail!("No data rows found in <logData><data>");
    }
    for (i, c) in columns.iter().enumerate() {
        if c.len() != nrows {
            bail!("Column {} has {} rows but expected {}", i, c.len(), nrows);
        }
    }

    // Build Arrow schema
    let fields: Vec<Field> = mnems
        .iter()
        .map(|m| Field::new(m, DataType::Float64, false))
        .collect();
    let schema = Arc::new(Schema::new(fields));

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(mnems.len());
    for col in &columns {
        arrays.push(Arc::new(Float64Array::from(col.clone())) as ArrayRef);
    }

    let batch = RecordBatch::try_new(schema.clone(), arrays)?;

    // Filename formatting
    let start_safe = iso_to_safe_filename(&start_dt)?;
    let end_safe = iso_to_safe_filename(&end_dt)?;
    let acq_safe = acq_f;

    let filename = format!(
        "{}_{}_{}_Silixa_{}_{}_{}sec.parquet",
        sanitize_token(wellname_from_cli),
        rec_mode,
        end_mode,
        start_safe,
        end_safe,
        acq_safe
    );

    std::fs::create_dir_all(out_dir).with_context(|| format!("create {:?}", out_dir))?;
    let out_path = out_dir.join(filename);

    // Parquet write props: ZSTD level 22 (max)
    let zstd_max = ZstdLevel::try_new(22).context("failed to set ZSTD level (1..=22)")?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd_max))
        .build();

    let out_file = File::create(&out_path).with_context(|| format!("create {:?}", out_path))?;
    let mut writer =
        ArrowWriter::try_new(out_file, schema, Some(props)).context("ArrowWriter init")?;
    writer.write(&batch).context("write batch")?;
    writer.close().context("close parquet")?;

    Ok(out_path)
}

fn iso_to_safe_filename(iso: &str) -> Result<String> {
    // "2026-01-20T09:28:34.310Z" -> "20260120T092834"
    let s = iso.trim();
    let dt: DateTime<FixedOffset> = DateTime::parse_from_rfc3339(s)
        .with_context(|| format!("Invalid RFC3339 datetime: {s:?}"))?;

    Ok(format!(
        // "{:04}{:02}{:02}T{:02}{:02}{:02}_{:03}{}",
        "{:04}{:02}{:02}T{:02}{:02}{:02}",
        dt.year(),
        dt.month(),
        dt.day(),
        dt.hour(),
        dt.minute(),
        dt.second(),
        // millis,
        // offset_s
    ))
}

fn sanitize_token(s: &str) -> String {
    // Keep [A-Za-z0-9_-], replace others with '_'
    s.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect()
}
