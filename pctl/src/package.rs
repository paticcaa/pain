//! An upload is data until an explicit deploy. Never unpack archive paths,
//! permissions, links or ownership into the manager's filesystem.
use crate::core::{self, BINARIES, MANIFEST};
use crate::error::{Error, Result};
use crate::model::Package;
use crate::store::{Store, ensure_directory, read_json, write_json};
use flate2::{Compression, bufread::GzDecoder, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Read, Seek, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};

const MAX_EXPANDED: u64 = 3 * 1024 * 1024 * 1024;
const MAX_METADATA: u64 = 64 * 1024;
const METADATA: &str = "package.json";

pub fn validate_id(id: &str) -> Result<()> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(Error::Invalid(
            "Expected a package ID from package list".into(),
        ));
    }
    Ok(())
}

fn directory(store: &Store, id: &str) -> Result<PathBuf> {
    validate_id(id)?;
    let packages = store.home.join("packages");
    let dir = packages.join(id);
    if packages.is_symlink() || dir.is_symlink() || !dir.is_dir() {
        return Err(Error::NotFound(format!("Unknown package: {id}")));
    }
    for file in BINARIES.into_iter().chain([MANIFEST, METADATA]) {
        if dir.join(file).is_symlink() {
            return Err(Error::Invalid("Unexpected link in package".into()));
        }
    }
    Ok(dir)
}

pub fn get(store: &Store, id: &str) -> Result<Package> {
    let dir = directory(store, id)?;
    let package: Package = read_json(&dir.join(METADATA))?
        .ok_or_else(|| Error::NotFound(format!("Missing package metadata: {id}")))?;
    if package.id != id || package.release != core::check_release(&dir)? {
        return Err(Error::Conflict(format!("Package metadata changed: {id}")));
    }
    Ok(package)
}

pub fn source(store: &Store, package: &Package) -> Result<PathBuf> {
    if get(store, &package.id)? != *package {
        return Err(Error::Conflict("The selected package has changed".into()));
    }
    directory(store, &package.id)
}

pub fn list(store: &Store) -> Result<Vec<Package>> {
    let root = store.home.join("packages");
    if !root.try_exists()? {
        return Ok(Vec::new());
    }
    ensure_directory(&root)?;
    let mut packages = Vec::new();
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if let Some(id) = entry.file_name().to_str()
            && validate_id(id).is_ok()
            && let Ok(package) = get(store, id)
        {
            packages.push(package);
        }
    }
    packages.sort_by(|a, b| (&a.name, &a.id).cmp(&(&b.name, &b.id)));
    Ok(packages)
}

// Hash the compressed bytes in the same pass as decompression. Only the
// digest is used as a directory name, even when two files have identical names.
struct ArchiveReader<R> {
    input: R,
    hash: Sha256,
}

impl<R: Read> Read for ArchiveReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.input.read(buf)?;
        self.hash.update(&buf[..n]);
        Ok(n)
    }
}

fn unpack(input: impl Read, stage: &Path) -> Result<String> {
    let mut reader = BufReader::new(ArchiveReader {
        input: input.take(rinne::MAX_UPLOAD_BYTES + 1),
        hash: Sha256::new(),
    });
    let decoder = GzDecoder::new(&mut reader);
    let mut archive = tar::Archive::new(decoder.take(MAX_EXPANDED + 1));
    // Read through the gzip trailer (including its CRC), even after tar padding.
    archive.set_ignore_zeros(true);
    let mut parent = None;
    let mut seen = HashSet::new();
    let mut remaining = MAX_EXPANDED;
    for (index, entry) in archive.entries()?.raw(true).enumerate() {
        let mut file = entry?;
        let size = file.size();
        if index >= 64 || size > remaining {
            return Err(Error::Invalid(
                "Too many entries or package exceeds 3 GiB unpacked".into(),
            ));
        }
        remaining -= size;
        let kind = file.header().entry_type();
        // Bound extended headers before parsing. Only timestamp metadata is needed.
        if kind.is_pax_local_extensions() && size <= MAX_METADATA {
            for field in file.pax_extensions()?.into_iter().flatten() {
                if !matches!(field?.key_bytes(), b"atime" | b"ctime" | b"mtime") {
                    return Err(Error::Invalid("Unsupported tar metadata".into()));
                }
            }
            continue;
        }
        let path = file.path()?.into_owned();
        if path
            .components()
            .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
        {
            return Err(Error::Invalid("Unsafe package path".into()));
        }
        if kind.is_dir() && size == 0 {
            continue;
        }
        if !kind.is_file() || size == 0 {
            return Err(Error::Invalid(
                "Expected non-empty regular files in the package".into(),
            ));
        }
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default();
        let dir = path.parent().unwrap_or(Path::new(""));
        if parent.get_or_insert_with(|| dir.to_owned()) != dir || !seen.insert(name.to_owned()) {
            return Err(Error::Invalid(
                "Expected one directory with no duplicate files".into(),
            ));
        }
        // A full installation may also contain the manager. Never install it.
        if name == "pctl" {
            continue;
        }
        let mode = if name == MANIFEST && size <= MAX_METADATA {
            0o600
        } else if BINARIES.contains(&name) && file.header().mode()? & 0o111 != 0 {
            0o700
        } else {
            return Err(Error::Invalid(format!(
                "Unexpected or non-executable package file: {name}"
            )));
        };
        let mut out = File::options()
            .write(true)
            .create_new(true)
            .mode(mode)
            .open(stage.join(name))?;
        if io::copy(&mut file, &mut out)? != size {
            return Err(Error::Invalid("Truncated package entry".into()));
        }
    }
    if archive.into_inner().limit() == 0
        || reader.get_ref().input.limit() == 0
        || !reader.fill_buf()?.is_empty()
    {
        return Err(Error::Invalid("Oversized package or trailing data".into()));
    }
    if !seen.contains(MANIFEST) || !BINARIES.iter().all(|name| seen.contains(*name)) {
        return Err(Error::Invalid(
            "Package must contain pain-core.json, yama, asura, oni and sad".into(),
        ));
    }
    Ok(format!("{:x}", reader.into_inner().hash.finalize()))
}

pub fn import(store: &Store, name: &str, input: impl Read) -> Result<Package> {
    if name.trim().is_empty()
        || name.len() > 255
        || name.contains(['/', '\\'])
        || name.chars().any(char::is_control)
    {
        return Err(Error::Invalid("Invalid package filename".into()));
    }
    let root = store.home.join("packages");
    ensure_directory(&root)?;
    let stage = tempfile::tempdir_in(&root)?;
    let id = unpack(input, stage.path()).map_err(|e| match e {
        Error::Io(ref err) if err.raw_os_error().is_none() => {
            Error::Invalid(format!("Invalid .tar.gz package: {err}"))
        }
        other => other,
    })?;
    let release = core::check_release(stage.path())?;
    if release.version.trim().is_empty()
        || release.version.len() > 128
        || release.version.chars().any(char::is_control)
    {
        return Err(Error::Invalid("Invalid core version".into()));
    }
    let package = Package {
        id,
        name: name.to_owned(),
        release,
    };
    write_json(&stage.path().join(METADATA), &package)?;
    let dest = root.join(&package.id);
    match fs::rename(stage.path(), &dest) {
        Ok(()) => Ok(package),
        Err(_) if dest.try_exists()? => get(store, &package.id),
        Err(e) => Err(e.into()),
    }
}

// Keep the archive private until the transport has exited successfully. In
// particular, a valid tar stream followed by a failed transfer is not a package.
fn fetch(store: &Store, name: &str, cmd: &mut Command, path: Option<&str>) -> Result<Package> {
    let mut archive = tempfile::tempfile_in(&store.home)?;
    let program = cmd.get_program().to_string_lossy().into_owned();
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| Error::Failed(format!("Cannot run {program}: {e}")))?;
    let transfer = (|| {
        let mut input = child.stdin.take().unwrap();
        if let Some(path) = path {
            writeln!(input, "{path}")?;
        }
        drop(input);
        let mut reader = child
            .stdout
            .take()
            .unwrap()
            .take(rinne::MAX_UPLOAD_BYTES + 1);
        if io::copy(&mut reader, &mut archive)? > rinne::MAX_UPLOAD_BYTES {
            return Err(Error::Invalid("Package exceeds 1 GiB".into()));
        }
        Ok(())
    })();
    if transfer.is_err() {
        let _ = child.kill();
    }
    let status = child.wait()?;
    transfer?;
    if !status.success() {
        return Err(Error::Failed(format!(
            "Package transfer failed ({program}, {status})"
        )));
    }
    archive.rewind()?;
    import(store, name, archive)
}

pub fn download(store: &Store, url: &str) -> Result<Package> {
    let invalid = || Error::Invalid("Expected an HTTP(S) URL without credentials".into());
    let uri: ureq::http::Uri = url.parse().map_err(|_| invalid())?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.host().is_none_or(str::is_empty)
        || uri.authority().is_some_and(|a| a.as_str().contains('@'))
        || url.contains(['\\', '#'])
    {
        return Err(invalid());
    }
    let name = uri
        .path()
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("pain-core.tar.gz");
    let mut curl = Command::new("curl");
    curl.args([
        "--disable",
        "--fail",
        "--silent",
        "--show-error",
        "--globoff",
        "--location",
        "--proto",
        "=http,https",
        "--proto-redir",
        "=http,https",
        "--max-redirs",
        "5",
        "--connect-timeout",
        "10",
        "--max-time",
        "600",
        "--url",
        url,
    ]);
    fetch(store, name, &mut curl, None)
}

pub fn remote(store: &Store, host: &str, path: &str) -> Result<Package> {
    if host.is_empty()
        || host.len() > 253
        || !host.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
    {
        return Err(Error::Invalid("Invalid SSH host".into()));
    }
    if !path.starts_with('/')
        || path.len() > 4096
        || path.chars().any(char::is_control)
        || !(path.ends_with(".tar.gz") || path.ends_with(".tgz"))
    {
        return Err(Error::Invalid(
            "Expected an absolute .tar.gz or .tgz path".into(),
        ));
    }
    // Pass the path as data, never as part of the remote shell command.
    let mut ssh = crate::node::ssh(host);
    ssh.arg(r#"IFS= read -r path && test -f "$path" && cat -- "$path""#);
    fetch(
        store,
        path.rsplit('/').next().unwrap(),
        &mut ssh,
        Some(path),
    )
}

// Distribute the cluster's pinned binaries, even if the original upload or
// the installation beside the manager has since changed.
pub fn bundle(entry: &crate::store::Entry) -> Result<File> {
    let file = tempfile::tempfile_in(&entry.dir)?;
    let mut tar = tar::Builder::new(GzEncoder::new(file, Compression::fast()));
    for name in BINARIES.into_iter().chain([MANIFEST]) {
        tar.append_path_with_name(entry.bin().join(name), name)?;
    }
    let mut file = tar.into_inner()?.finish()?;
    file.rewind()?;
    Ok(file)
}

pub fn install_bundle(entry: &crate::store::Entry) -> Result<crate::model::Release> {
    if entry.bin().exists() {
        return core::check_release(&entry.bin());
    }
    let stage = tempfile::tempdir_in(&entry.dir)?;
    unpack(io::stdin().lock(), stage.path())?;
    let release = core::check_release(stage.path())?;
    if entry
        .config
        .package
        .as_ref()
        .is_some_and(|p| p.release != release)
    {
        return Err(Error::Conflict("Unexpected Pain release on worker".into()));
    }
    fs::rename(stage.path(), entry.bin())?;
    Ok(release)
}
