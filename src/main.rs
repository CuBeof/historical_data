mod binance;
mod pipeline;
use anyhow::{Context, Result, ensure};
use chrono::{Datelike, NaiveDate};
use clap::{Parser, ValueEnum};
use nautilus_persistence::backend::catalog::ParquetDataCatalog;
use std::{io::Read, path::PathBuf};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Dataset {
    Klines,
    AggTrades,
}
#[derive(Debug, Clone, Copy, ValueEnum)]
enum Exchange {
    BinanceSpot,
}

#[derive(Parser, Debug)]
#[command(about = "Download verified exchange archives and write native Nautilus Parquet catalogs")]
struct Args {
    #[arg(long, value_enum, default_value = "binance-spot")]
    exchange: Exchange,
    #[arg(long, default_value = "XAUTUSDC")]
    symbol: String,
    #[arg(long, default_value = "2026-03")]
    start: String,
    #[arg(long, default_value = "2026-11")]
    end: String,
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "klines,agg-trades"
    )]
    datasets: Vec<Dataset>,
    #[arg(long,default_value="1s",value_parser=["1s","1m"])]
    interval: String,
    #[arg(long, default_value_t = 2)]
    price_precision: u8,
    #[arg(long, default_value_t = 4)]
    size_precision: u8,
    #[arg(long, default_value = "catalog")]
    catalog: PathBuf,
    #[arg(long, default_value = "cache")]
    cache: PathBuf,
    /// Configured rclone Drive remote/path. Upload immediately after each completed archive.
    #[arg(
        long,
        required_unless_present = "local_only",
        conflicts_with = "local_only"
    )]
    drive: Option<String>,
    #[arg(long)]
    local_only: bool,
}
struct Job {
    symbol: String,
    month: String,
    dataset: Dataset,
    interval: String,
    price_precision: u8,
    size_precision: u8,
}
impl Job {
    fn bounds(&self) -> Result<(u64, u64)> {
        let start = month(&self.month)?;
        let end = next_month(start)?;
        let ns = |d: NaiveDate| -> Result<u64> {
            Ok(d.and_hms_opt(0, 0, 0)
                .context("invalid date")?
                .and_utc()
                .timestamp_nanos_opt()
                .context("date out of range")?
                .try_into()?)
        };
        Ok((ns(start)?, ns(end)?))
    }
}
struct Written {
    path: PathBuf,
    rows: usize,
    first: u64,
    last: u64,
}
trait MarketSource {
    fn cache_key(&self) -> &str;
    fn archive_url(&self, job: &Job) -> String;
    fn convert(
        &self,
        job: &Job,
        reader: &mut dyn Read,
        catalog: &ParquetDataCatalog,
    ) -> Result<Written>;
}
fn month(s: &str) -> Result<NaiveDate> {
    ensure!(s.len() == 7, "month must be YYYY-MM");
    Ok(NaiveDate::parse_from_str(&format!("{s}-01"), "%Y-%m-%d")?)
}
fn next_month(d: NaiveDate) -> Result<NaiveDate> {
    NaiveDate::from_ymd_opt(d.year() + i32::from(d.month() == 12), d.month() % 12 + 1, 1)
        .context("month out of range")
}
fn main() -> Result<()> {
    let args = Args::parse();
    ensure!(
        !args.symbol.is_empty()
            && args
                .symbol
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit()),
        "invalid symbol"
    );
    ensure!(
        args.price_precision <= 16 && args.size_precision <= 16,
        "precision out of range"
    );
    let mut date = month(&args.start)?;
    let end = month(&args.end)?;
    ensure!(date <= end, "start after end");
    let source: Box<dyn MarketSource> = match args.exchange {
        Exchange::BinanceSpot => Box::new(binance::BinanceSpot),
    };
    while date <= end {
        for &dataset in &args.datasets {
            let job = Job {
                symbol: args.symbol.clone(),
                month: date.format("%Y-%m").to_string(),
                dataset,
                interval: args.interval.clone(),
                price_precision: args.price_precision,
                size_precision: args.size_precision,
            };
            pipeline::run(
                source.as_ref(),
                &job,
                &args.catalog,
                &args.cache,
                args.drive.as_deref(),
            )
            .with_context(|| format!("{} {} {:?}", job.symbol, job.month, job.dataset))?;
        }
        date = next_month(date)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rollover() {
        assert_eq!(
            next_month(month("2026-12").unwrap()).unwrap(),
            month("2027-01").unwrap()
        );
    }
}
