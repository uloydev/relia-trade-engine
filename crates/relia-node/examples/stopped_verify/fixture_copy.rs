use super::*;
use rustix::fs::{
    flock, openat2, renameat_with, Dir, FlockOperation, Mode as FileMode, OFlags, RenameFlags,
    ResolveFlags, CWD,
};
use std::{
    fs::File,
    io::{self, Read},
    os::fd::AsRawFd,
    os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
};

const FILE_LIMIT: usize = 64;
const BYTE_LIMIT: u64 = 1024 * MIB;
pub const AUDIT: &str = "fixture-compliance";

fn names(dir: &File, max: usize) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in Dir::read_from(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_str()?;
        if name != "." && name != ".." {
            require!(names.len() < max, "fixture directory exceeds {max} entries");
            names.push(name.to_string());
        }
    }
    Ok(names)
}

fn child(dir: &File, name: &str, flags: OFlags) -> Result<File> {
    Ok(openat2(
        dir,
        name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK | flags,
        FileMode::empty(),
        ResolveFlags::BENEATH | ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_XDEV,
    )?
    .into())
}

fn copy_file(dir: &File, name: &str, out: &Path, max: u64, remaining: &mut u64) -> Result<u64> {
    let mut src = child(dir, name, OFlags::empty())?;
    let st = src.metadata()?;
    require!(
        st.is_file() && st.nlink() == 1,
        "expected singly linked regular file: {name}"
    );
    let size = st.len();
    require!(
        size <= max && size <= *remaining,
        "fixture exceeds file or total byte cap: {name}"
    );
    if name == "subjects.json" {
        require!(
            st.mode() & 0o077 == 0,
            "subject vault permits access by other users"
        );
    }
    let mut dst = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(out.join(name))?;
    let n = io::copy(&mut (&mut src).take(size), &mut dst)?;
    dst.sync_all()?;
    let after = src.metadata()?;
    require!(
        n == size
            && after.len() == size
            && (after.ctime(), after.ctime_nsec()) == (st.ctime(), st.ctime_nsec()),
        "changed during copy: {name}"
    );
    *remaining -= n;
    Ok(n)
}

fn open_dir(path: &Path) -> Result<File> {
    Ok(openat2(
        CWD,
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        FileMode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )?
    .into())
}

pub fn copy(
    source: &Path,
    seen: &mut BTreeSet<(u64, u64)>,
    parent: &Path,
) -> Result<tempfile::TempDir> {
    let root = open_dir(source)?;
    flock(&root, FlockOperation::NonBlockingLockShared)?;
    let stat = root.metadata()?;
    require!(
        seen.insert((stat.dev(), stat.ino())),
        "repeated source directory inode"
    );
    require!(
        !parent.canonicalize()?.starts_with(source.canonicalize()?),
        "copy destination inside source"
    );
    let out = tempfile::Builder::new()
        .prefix("relia-stopped-segmented-")
        .permissions(fs::Permissions::from_mode(0o700))
        .tempdir_in(parent)?;
    let mut remaining = BYTE_LIMIT;
    let root_names = names(&root, 16)?;
    require!(
        root_names.iter().any(|n| n == "wal.log"),
        "missing candidate WAL fence"
    );
    for name in root_names {
        match name.as_str() {
            "wal.log" => {
                let fence = child(&root, &name, OFlags::DIRECTORY)?;
                let dst = out.path().join(&name);
                fs::create_dir(&dst)?;
                let files = names(&fence, 3)?;
                require!(
                    files.iter().any(|s| s == "identity") && files.iter().any(|s| s == "segments"),
                    "incomplete candidate layout"
                );
                for file in files {
                    match file.as_str() {
                        "identity" => require!(
                            copy_file(&fence, &file, &dst, 16, &mut remaining)? == 16,
                            "invalid fixture identity length"
                        ),
                        "clean" => {
                            copy_file(&fence, &file, &dst, 4096, &mut remaining)?;
                        }
                        "segments" => {
                            let journal = child(&fence, &file, OFlags::DIRECTORY)?;
                            let segments = dst.join(&file);
                            fs::create_dir(&segments)?;
                            for name in names(&journal, FILE_LIMIT)? {
                                let max = if name == "checkpoint" || name == ".checkpoint.tmp" {
                                    256 * MIB
                                } else {
                                    64 * MIB
                                };
                                copy_file(&journal, &name, &segments, max, &mut remaining)?;
                            }
                            File::open(&segments)?.sync_all()?;
                        }
                        _ => return Err(format!("unknown candidate WAL object: {file}").into()),
                    }
                }
                File::open(&dst)?.sync_all()?;
            }
            "snapshot.bin" | ".snapshot.bin.tmp" => {
                copy_file(&root, &name, out.path(), 256 * MIB, &mut remaining)?;
            }
            "export" => {
                let export = child(&root, &name, OFlags::DIRECTORY)?;
                let dst = out.path().join(&name);
                fs::create_dir(&dst)?;
                for file in names(&export, FILE_LIMIT)? {
                    copy_file(&export, &file, &dst, 16 * MIB, &mut remaining)?;
                }
                File::open(&dst)?.sync_all()?;
            }
            AUDIT => {
                let audit = child(&root, &name, OFlags::DIRECTORY)?;
                let dst = out.path().join(&name);
                fs::create_dir(&dst)?;
                for file in names(&audit, FILE_LIMIT)? {
                    let max = match file.as_str() {
                        "audit.log" => 512 * MIB,
                        "audit.head" | "audit.head.tmp" => 4096,
                        "subjects.json" | "subjects.json.tmp" => MIB,
                        "write.lock" => 0,
                        _ if file.starts_with("write.lock.stale-") => 0,
                        _ => return Err(format!("unknown candidate audit object: {file}").into()),
                    };
                    copy_file(&audit, &file, &dst, max, &mut remaining)?;
                }
                File::open(&dst)?.sync_all()?;
            }
            _ => return Err(format!("mixed or unsupported candidate root object: {name}").into()),
        }
    }
    File::open(out.path())?.sync_all()?;
    Ok(out)
}

/// Publish without replacing evidence. Even if inspection later fails this copy remains intact.
pub fn capture(source: &Path, dest: &Path) -> Result<()> {
    require!(dest.is_absolute(), "--copy-to requires a new absolute path");
    let parent = open_dir(dest.parent().ok_or("missing destination parent")?)?;
    require!(
        parent.metadata()?.mode() & 0o077 == 0,
        "capture parent must be private"
    );
    let name = dest.file_name().ok_or("invalid destination name")?;
    let pinned = PathBuf::from(format!("/proc/self/fd/{}", parent.as_raw_fd()));
    let tmp = copy(source, &mut BTreeSet::new(), &pinned)?;
    renameat_with(
        &parent,
        tmp.path().file_name().ok_or("invalid temporary path")?,
        &parent,
        name,
        RenameFlags::NOREPLACE,
    )?;
    let _ = tmp.keep();
    parent.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn layout() -> tempfile::TempDir {
        let tmp = tempfile::tempdir().unwrap();
        let fence = tmp.path().join("wal.log");
        fs::create_dir_all(fence.join("segments")).unwrap();
        fs::write(fence.join("identity"), [1; 16]).unwrap();
        fs::write(fence.join("segments/epoch-1"), b"segment").unwrap();
        fs::write(fence.join("clean"), b"marker").unwrap();
        tmp
    }

    #[test]
    fn capture_complete_without_overwriting_or_following_links() {
        let src = layout();
        let private = tempfile::tempdir().unwrap();
        fs::set_permissions(private.path(), fs::Permissions::from_mode(0o700)).unwrap();
        let dest = private.path().join("copy");
        capture(src.path(), &dest).unwrap();
        for name in [
            "wal.log/identity",
            "wal.log/clean",
            "wal.log/segments/epoch-1",
        ] {
            assert_eq!(
                fs::read(src.path().join(name)).unwrap(),
                fs::read(dest.join(name)).unwrap()
            );
        }
        assert!(capture(src.path(), &dest).is_err());
        let nested = src.path().join("wal.log/segments/bad");
        symlink(src.path().join("wal.log/identity"), &nested).unwrap();
        assert!(capture(src.path(), &private.path().join("broken")).is_err());
        assert!(!private.path().join("broken").exists());
        fs::remove_file(nested).unwrap();
        symlink(src.path(), private.path().join("alias")).unwrap();
        assert!(capture(
            &private.path().join("alias"),
            &private.path().join("broken")
        )
        .is_err());
    }

    #[test]
    fn reject_writer_lock_mixed_roots_excess_files_and_oversized_segment() {
        let src = layout();
        let run = || copy(src.path(), &mut BTreeSet::new(), &std::env::temp_dir());
        let fd = File::open(src.path()).unwrap();
        flock(&fd, FlockOperation::NonBlockingLockExclusive).unwrap();
        assert!(run().is_err());
        drop(fd);
        let legacy = src.path().join("wal.meta");
        fs::write(&legacy, []).unwrap();
        assert!(run().is_err());
        fs::remove_file(legacy).unwrap();
        let dir = src.path().join("wal.log/segments");
        let path = dir.join("large");
        File::create(&path).unwrap().set_len(64 * MIB + 1).unwrap();
        assert!(run().is_err());
        fs::remove_file(path).unwrap();
        for i in 0..FILE_LIMIT {
            File::create(dir.join(i.to_string())).unwrap();
        }
        assert!(run().is_err());
    }
}
