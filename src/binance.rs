use crate::{Dataset, Job, MarketSource, Written};
use anyhow::{Context, Result, bail, ensure};
use csv::StringRecord;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Bar, BarType, TradeTick},
    enums::AggressorSide,
    identifiers::{InstrumentId, TradeId},
    types::{Price, Quantity},
};
use nautilus_persistence::backend::catalog::ParquetDataCatalog;
use std::{io::Read, path::PathBuf};

pub struct BinanceSpot;

impl MarketSource for BinanceSpot {
    fn cache_key(&self) -> &str {
        "binance-spot"
    }
    fn archive_url(&self, job: &Job) -> String {
        let sym = &job.symbol;
        let month = &job.month;
        let suffix = match job.dataset {
            Dataset::Klines => format!("klines/{sym}/{i}/{sym}-{i}-{month}.zip", i = job.interval),
            Dataset::AggTrades => format!("aggTrades/{sym}/{sym}-aggTrades-{month}.zip"),
        };
        format!("https://data.binance.vision/data/spot/monthly/{suffix}")
    }
    fn convert(
        &self,
        job: &Job,
        reader: &mut dyn Read,
        catalog: &ParquetDataCatalog,
    ) -> Result<Written> {
        let id: InstrumentId = format!("{}.BINANCE", job.symbol).parse()?;
        let mut csv = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(reader);
        let mut previous = 0u64;
        let (start, end) = job.bounds()?;
        let mut rows = 0usize;
        let mut first = None;
        let mut accept = |ts: u64, is_bar: bool| -> Result<()> {
            ensure!(ts >= previous, "timestamp out of order at row {}", rows + 1);
            ensure!(
                if is_bar {
                    ts > start && ts <= end
                } else {
                    ts >= start && ts < end
                },
                "timestamp outside archive month: {ts}"
            );
            previous = ts;
            first.get_or_insert(ts);
            rows += 1;
            Ok(())
        };
        let path: PathBuf = match job.dataset {
            Dataset::Klines => {
                let (name, duration) = match job.interval.as_str() {
                    "1s" => ("1-SECOND", 1_000_000_000),
                    "1m" => ("1-MINUTE", 60_000_000_000),
                    _ => bail!("unsupported interval"),
                };
                let bt: BarType = format!("{id}-{name}-LAST-EXTERNAL").parse()?;
                let mut data = Vec::new();
                for record in csv.records() {
                    let r = record?;
                    ensure!(r.len() == 12, "expected 12 kline fields");
                    let (open, _) = timestamp(field(&r, 0)?)?;
                    let (close, unit) = timestamp(field(&r, 6)?)?;
                    let ts = close.checked_add(unit).context("timestamp overflow")?;
                    ensure!(
                        ts.checked_sub(open) == Some(duration),
                        "invalid kline duration"
                    );
                    accept(ts, true)?;
                    let t = UnixNanos::from(ts);
                    data.push(Bar::new_checked(
                        bt,
                        price(&r, 1, job)?,
                        price(&r, 2, job)?,
                        price(&r, 3, job)?,
                        price(&r, 4, job)?,
                        qty(&r, 5, job)?,
                        t,
                        t,
                    )?);
                }
                ensure!(!data.is_empty(), "empty archive");
                catalog.write_to_parquet(&data, None, None, None)?
            }
            Dataset::AggTrades => {
                let mut data = Vec::new();
                let mut last_id = None;
                for record in csv.records() {
                    let r = record?;
                    ensure!(r.len() == 8, "expected 8 aggTrade fields");
                    let agg_id: u64 = field(&r, 0)?.parse()?;
                    ensure!(
                        last_id.is_none_or(|last| agg_id > last),
                        "non-increasing aggTrade ID"
                    );
                    last_id = Some(agg_id);
                    let (ts, _) = timestamp(field(&r, 5)?)?;
                    accept(ts, false)?;
                    let side = match field(&r, 6)?.to_ascii_lowercase().as_str() {
                        "true" => AggressorSide::Seller,
                        "false" => AggressorSide::Buyer,
                        _ => bail!("invalid isBuyerMaker"),
                    };
                    let t = UnixNanos::from(ts);
                    data.push(TradeTick::new_checked(
                        id,
                        price(&r, 1, job)?,
                        qty(&r, 2, job)?,
                        side,
                        TradeId::new_checked(field(&r, 0)?)?,
                        t,
                        t,
                    )?);
                }
                ensure!(!data.is_empty(), "empty archive");
                catalog.write_to_parquet(&data, None, None, None)?
            }
        };
        Ok(Written {
            path,
            rows,
            first: first.context("empty archive")?,
            last: previous,
        })
    }
}

fn field(r: &StringRecord, i: usize) -> Result<&str> {
    r.get(i).context("missing CSV field")
}

// Binance Spot archives use microseconds from 2025, milliseconds previously.
fn timestamp(s: &str) -> Result<(u64, u64)> {
    let value: u64 = s.parse()?;
    let unit = match s.len() {
        13 => 1_000_000,
        16 => 1_000,
        _ => bail!("unexpected timestamp precision: {s}"),
    };
    Ok((value.checked_mul(unit).context("timestamp overflow")?, unit))
}

// No rounding or float conversion. Reject a source precision incompatible with the instrument.
fn normalize(s: &str, precision: u8) -> Result<String> {
    let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
    ensure!(
        !whole.is_empty()
            && whole.bytes().all(|b| b.is_ascii_digit())
            && frac.bytes().all(|b| b.is_ascii_digit()),
        "invalid decimal {s}"
    );
    let p = precision as usize;
    ensure!(
        frac.get(p..).unwrap_or("").bytes().all(|b| b == b'0'),
        "precision loss: {s} ({precision} dp)"
    );
    if p == 0 {
        return Ok(whole.to_string());
    }
    Ok(format!(
        "{whole}.{:0<width$}",
        &frac[..frac.len().min(p)],
        width = p
    ))
}
fn price(r: &StringRecord, i: usize, j: &Job) -> Result<Price> {
    normalize(field(r, i)?, j.price_precision)?
        .parse()
        .map_err(anyhow::Error::msg)
}
fn qty(r: &StringRecord, i: usize, j: &Job) -> Result<Quantity> {
    normalize(field(r, i)?, j.size_precision)?
        .parse()
        .map_err(anyhow::Error::msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn epoch_units() {
        assert_eq!(
            timestamp("1774533600000000").unwrap(),
            (1774533600000000000, 1000)
        );
        assert_eq!(
            timestamp("1774533600000").unwrap(),
            (1774533600000000000, 1000000)
        );
    }
    #[test]
    fn native_fixture() {
        let tmp = tempfile::tempdir().unwrap();
        let cat =
            ParquetDataCatalog::from_uri(tmp.path().to_str().unwrap(), None, None, None, None)
                .unwrap();
        let mut j = Job {
            symbol: "XAUTUSDC".into(),
            month: "2026-03".into(),
            dataset: Dataset::Klines,
            interval: "1s".into(),
            price_precision: 2,
            size_precision: 4,
        };
        let mut bar=&b"1774533600000000,4415.01000000,4415.01000000,4415.01000000,4415.01000000,0.00120000,1774533600999999,5.29801200,1,0.00120000,5.29801200,0\n"[..];
        let written = BinanceSpot.convert(&j, &mut bar, &cat).unwrap();
        assert_eq!(written.rows, 1);
        assert_eq!(written.first, 1774533601000000000);
        assert!(written.path.to_string_lossy().contains("bars/"));
        j.dataset = Dataset::AggTrades;
        let mut trade = &b"0,4415.01000000,0.00120000,0,0,1774533600000000,False,True\n"[..];
        let written = BinanceSpot.convert(&j, &mut trade, &cat).unwrap();
        assert_eq!(written.rows, 1);
        assert_eq!(written.first, 1774533600000000000);
        assert!(written.path.to_string_lossy().contains("trades/"));
    }
    #[test]
    fn exact_precision() {
        assert_eq!(normalize("4415.01000000", 2).unwrap(), "4415.01");
        assert_eq!(normalize("0.0012", 8).unwrap(), "0.00120000");
        assert!(normalize("1.001", 2).is_err());
    }
}
