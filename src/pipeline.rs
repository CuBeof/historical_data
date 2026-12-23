use crate::{Job, MarketSource};
use anyhow::{Context, Result, ensure};
use nautilus_persistence::backend::catalog::ParquetDataCatalog;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Read,
    path::{Path, PathBuf},
    process::Command,
};
use zip::ZipArchive;

fn command(program: &str, args: &[&str]) -> Result<()> {
    let status = Command::new(program)
        .args(args)
        .status()
        .with_context(|| format!("launch {program}"))?;
    ensure!(status.success(), "{program} failed: {status}");
    Ok(())
}
fn hash(path: &Path) -> Result<String> {
    let mut f = fs::File::open(path)?;
    let mut digest = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let n = f.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    Ok(format!("{:x}", digest.finalize()))
}
fn curl(url: &str, path: &Path) -> Result<()> {
    command(
        "curl",
        &[
            "--fail",
            "--location",
            "--silent",
            "--show-error",
            "--retry",
            "3",
            "--connect-timeout",
            "30",
            "--max-time",
            "900",
            "--output",
            path.to_str().context("non-UTF8 path")?,
            url,
        ],
    )
}
fn download(url: &str, cache: &Path) -> Result<PathBuf> {
    let name = url.rsplit('/').next().context("URL missing filename")?;
    fs::create_dir_all(cache)?;
    let dest = cache.join(name);
    let tmp = tempfile::tempdir_in(cache)?;
    let checksum = tmp.path().join("checksum");
    curl(&format!("{url}.CHECKSUM"), &checksum)?;
    let text = fs::read_to_string(checksum)?;
    let expected = text.split_whitespace().next().context("empty checksum")?;
    ensure!(
        expected.len() == 64 && expected.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid SHA256"
    );
    if dest.exists() && hash(&dest)?.eq_ignore_ascii_case(expected) {
        return Ok(dest);
    }
    let pending = tmp.path().join(name);
    curl(url, &pending)?;
    ensure!(
        hash(&pending)?.eq_ignore_ascii_case(expected),
        "SHA256 mismatch: {name}"
    );
    fs::rename(pending, &dest)?;
    Ok(dest)
}

pub fn run(
    source: &dyn MarketSource,
    job: &Job,
    root: &Path,
    cache: &Path,
    drive: Option<&str>,
) -> Result<()> {
    let url = source.archive_url(job);
    let zip_path = download(&url, &cache.join(source.cache_key()))?;
    fs::create_dir_all(root)?;
    let root = fs::canonicalize(root)?;
    // Write in an isolated catalog; incomplete data is never uploaded.
    let stage = tempfile::tempdir_in(&root)?;
    let cat = ParquetDataCatalog::from_uri(
        stage.path().to_str().context("non-UTF8 path")?,
        None,
        Some(65_536),
        None,
        None,
    )?;
    let mut zip = ZipArchive::new(fs::File::open(&zip_path)?)?;
    ensure!(zip.len() == 1, "expected exactly one CSV in archive");
    let mut entry = zip.by_index(0)?;
    ensure!(
        entry.is_file() && entry.name().ends_with(".csv"),
        "unexpected ZIP contents"
    );
    let written = source.convert(job, &mut entry, &cat)?;
    // Nautilus returns the path relative to its object store.
    let relative = if written.path.is_absolute() {
        written.path.strip_prefix(stage.path())?.to_path_buf()
    } else {
        written.path
    };
    let src = stage.path().join(&relative);
    let dest = root.join(&relative);
    fs::create_dir_all(dest.parent().context("missing parent")?)?;
    if dest.exists() {
        ensure!(
            hash(&src)? == hash(&dest)?,
            "existing catalog conflict: {}",
            dest.display()
        );
    } else {
        // Same filesystem: atomic exclusive publication of the completed file.
        fs::hard_link(&src, &dest).context("publish completed parquet")?;
    }
    // Rclone rechecks checksums and retries; never uses sync/delete. Credentials stay with rclone.
    if let Some(remote) = drive {
        let remote = format!(
            "{}/{}",
            remote.trim_end_matches('/'),
            relative.to_string_lossy().replace('\\', "/")
        );
        command(
            "rclone",
            &[
                "copyto",
                dest.to_str().context("non-UTF8 path")?,
                &remote,
                "--checksum",
                "--immutable",
                "--retries",
                "5",
            ],
        )?;
    }
    println!(
        "{} rows={} first_ns={} last_ns={} sha256={} uploaded={}",
        relative.display(),
        written.rows,
        written.first,
        written.last,
        hash(&dest)?,
        drive.is_some()
    );
    Ok(())
}
