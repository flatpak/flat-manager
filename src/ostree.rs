pub use flat_manager_common::ostree::*;

use libostree::gio::prelude::*;
use libostree::glib::translate::{from_glib, IntoGlib};
use libostree::{gio, glib, ObjectName, ObjectType};
use std::collections::{HashMap, HashSet};
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use std::{fs, io};
use tokio::process::Command;
use tokio::time::timeout;

fn internal_error(e: impl std::fmt::Display) -> OstreeError {
    OstreeError::InternalError(e.to_string())
}

pub fn list_ref_commits(repo_path: &Path) -> Result<HashMap<String, String>, OstreeError> {
    let refs = open_repo(repo_path)?
        .list_refs(None, gio::Cancellable::NONE)
        .map_err(internal_error)?;
    Ok(refs
        .into_iter()
        .map(|(ref_name, commit)| (ref_name.to_string(), commit.to_string()))
        .collect())
}

fn load_superblock(delta_path: &Path) -> Result<Option<glib::Variant>, OstreeError> {
    match fs::read(delta_path.join("superblock")) {
        Ok(data) => Ok(Some(glib::Variant::from_data_with_type(
            data,
            glib::VariantTy::new("(a{sv}tayay(a{sv}aya(say)sstayay)aya(uayttay)a(yaytt))").unwrap(),
        ))),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(internal_error(e)),
    }
}

fn object_name(objtype: u8, checksum: &[u8]) -> ObjectName {
    ObjectName::new(hex::encode(checksum), unsafe {
        from_glib::<_, ObjectType>(objtype as i32)
    })
}

fn delta_objects(superblock: &glib::Variant) -> (HashSet<ObjectName>, HashSet<ObjectName>) {
    let mut parts = HashSet::new();
    for header in superblock.child_value(6).iter() {
        let objects = header.child_value(4);
        for object in objects.fixed_array::<u8>().unwrap().chunks(33) {
            parts.insert(object_name(object[0], &object[1..]));
        }
    }
    let fallbacks = superblock
        .child_value(7)
        .iter()
        .map(|fallback| {
            object_name(
                fallback.child_value(0).get::<u8>().unwrap(),
                fallback.child_value(1).fixed_array::<u8>().unwrap(),
            )
        })
        .collect();
    (parts, fallbacks)
}

fn reachable_objects(
    repo: &libostree::Repo,
    commit: &str,
) -> Result<HashSet<ObjectName>, OstreeError> {
    repo.traverse_commit(commit, 0, gio::Cancellable::NONE)
        .map_err(internal_error)
}

fn push_varint(buf: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        buf.push(n as u8 | 0x80);
        n >>= 7;
    }
    buf.push(n as u8);
}

fn write_part(
    repo: &libostree::Repo,
    objects: &[ObjectName],
    path: &Path,
    swap_endian: bool,
) -> Result<glib::Variant, OstreeError> {
    let (mut modes, mut xattrs) = (Vec::new(), Vec::new());
    let (mut payload, mut ops, mut names) = (Vec::new(), Vec::new(), Vec::new());
    for object in objects {
        let offset = payload.len();
        ops.push(b'S');
        if object.object_type() == ObjectType::File {
            let (stream, info, object_xattrs) = repo
                .load_file(object.checksum(), gio::Cancellable::NONE)
                .map_err(internal_error)?;
            match stream {
                Some(stream) => {
                    stream
                        .into_read()
                        .read_to_end(&mut payload)
                        .map_err(internal_error)?;
                }
                None => payload.extend_from_slice(
                    info.symlink_target()
                        .unwrap_or_default()
                        .as_os_str()
                        .as_bytes(),
                ),
            }
            push_varint(&mut ops, modes.len() as u64);
            push_varint(&mut ops, xattrs.len() as u64);
            modes.push((
                info.attribute_uint32("unix::uid").to_be(),
                info.attribute_uint32("unix::gid").to_be(),
                info.attribute_uint32("unix::mode").to_be(),
            ));
            xattrs.push(object_xattrs);
        } else {
            let metadata = repo
                .load_variant(object.object_type(), object.checksum())
                .map_err(internal_error)?;
            payload.extend_from_slice(metadata.data());
        }
        push_varint(&mut ops, (payload.len() - offset) as u64);
        push_varint(&mut ops, offset as u64);
        names.push(object.object_type().into_glib() as u8);
        names.extend(hex::decode(object.checksum()).map_err(internal_error)?);
    }

    let content = glib::Variant::tuple_from_iter([
        modes.to_variant(),
        glib::Variant::array_from_iter_with_type(glib::VariantTy::new("a(ayay)").unwrap(), xattrs),
        glib::Variant::array_from_fixed_array(&payload),
        glib::Variant::array_from_fixed_array(&ops),
    ]);
    let mut xz = std::process::Command::new("xz")
        .arg("--stdout")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| OstreeError::ExecFailed("xz".to_string(), e.to_string()))?;
    let mut stdin = xz.stdin.take().unwrap();
    let data = content.data();
    let (written, output) = std::thread::scope(|s| {
        let writer = s.spawn(move || stdin.write_all(data));
        let output = xz.wait_with_output();
        (writer.join().unwrap(), output)
    });
    let output = output.map_err(|e| OstreeError::ExecFailed("xz".to_string(), e.to_string()))?;
    written.map_err(internal_error)?;
    if !output.status.success() {
        return Err(OstreeError::CommandFailed(
            "xz".to_string(),
            String::from_utf8_lossy(&output.stderr).trim().to_string(),
        ));
    }
    let mut part = vec![b'x'];
    part.extend_from_slice(&output.stdout);
    fs::write(path, &part).map_err(internal_error)?;

    let mut checksum = glib::Checksum::new(glib::ChecksumType::Sha256).unwrap();
    checksum.update(&part);
    let size = |n: usize| {
        if swap_endian {
            (n as u64).swap_bytes()
        } else {
            n as u64
        }
    };
    Ok(glib::Variant::tuple_from_iter([
        0u32.to_variant(),
        glib::Variant::array_from_fixed_array(&checksum.digest()),
        size(part.len()).to_variant(),
        size(payload.len()).to_variant(),
        glib::Variant::array_from_fixed_array(&names),
    ]))
}

pub fn rekey_delta(
    src_repo: &Path,
    dst_repo: &Path,
    delta: &Delta,
    to: &str,
) -> Result<(), OstreeError> {
    let dst_delta = Delta::new(delta.from.as_deref(), to);
    let src_path = delta.delta_path(src_repo)?;
    let Some(superblock) = load_superblock(&src_path)? else {
        return Ok(());
    };

    let commitmeta_key = |delta: &Delta| -> Result<String, OstreeError> {
        let name = delta.to_name()?;
        Ok(format!("deltas/{}/{}/commitmeta", &name[..2], &name[2..]))
    };
    let repo = open_repo(dst_repo)?;
    let commit = repo
        .load_variant(ObjectType::Commit, to)
        .map_err(|e| OstreeError::NoSuchCommit(format!("{to}: {e}")))?;
    let metadata = glib::VariantDict::new(Some(&superblock.child_value(0)));

    let (parts, fallbacks) = delta_objects(&superblock);
    let base = match &delta.from {
        Some(from) => reachable_objects(&repo, from)?,
        None => HashSet::new(),
    };
    let missing: Vec<ObjectName> = reachable_objects(&repo, to)?
        .into_iter()
        .filter(|o| o.object_type() != ObjectType::Commit)
        .filter(|o| !parts.contains(o) && !fallbacks.contains(o) && !base.contains(o))
        .collect();
    let endianness = metadata.lookup::<u8>("ostree.endianness").ok().flatten();
    if !missing.is_empty() && !matches!(endianness, Some(b'l' | b'B')) {
        return Ok(());
    }
    let swap_endian = endianness
        == Some(if cfg!(target_endian = "big") {
            b'l'
        } else {
            b'B'
        });

    metadata.remove(&commitmeta_key(delta)?);
    if let Some(detached) = repo
        .read_commit_detached_metadata(to, gio::Cancellable::NONE)
        .map_err(internal_error)?
    {
        metadata.insert_value(&commitmeta_key(&dst_delta)?, &detached);
    }

    let tmp = tempfile::TempDir::new_in(dst_repo.join("tmp")).map_err(internal_error)?;
    let staged_path = tmp.path().join("delta");
    let mut headers: Vec<glib::Variant> = superblock.child_value(6).iter().collect();
    link_parts(&src_path, &staged_path, headers.len())?;
    if !missing.is_empty() {
        let part_path = staged_path.join(headers.len().to_string());
        headers.push(write_part(&repo, &missing, &part_path, swap_endian)?);
    }

    let superblock = glib::Variant::tuple_from_iter([
        metadata.end(),
        superblock.child_value(1),
        superblock.child_value(2),
        glib::Variant::array_from_fixed_array(&hex::decode(to).map_err(internal_error)?),
        commit,
        superblock.child_value(5),
        glib::Variant::array_from_iter_with_type(
            glib::VariantTy::new("(uayttay)").unwrap(),
            headers,
        ),
        superblock.child_value(7),
    ]);
    fs::write(staged_path.join("superblock"), superblock.data()).map_err(internal_error)?;

    let dst_path = dst_delta.delta_path(dst_repo)?;
    fs::create_dir_all(dst_path.parent().unwrap()).map_err(internal_error)?;
    fs::rename(&staged_path, &dst_path).map_err(internal_error)
}

fn link_parts(src_path: &Path, dst_path: &Path, n_parts: usize) -> Result<(), OstreeError> {
    fs::create_dir(dst_path).map_err(internal_error)?;
    for i in 0..n_parts {
        fs::hard_link(src_path.join(i.to_string()), dst_path.join(i.to_string()))
            .map_err(internal_error)?;
    }
    Ok(())
}

pub fn validate_delta(repo_path: &Path, delta: &Delta) -> Result<(), OstreeError> {
    let delta_path = delta.delta_path(repo_path)?;
    let Some(superblock) = load_superblock(&delta_path)? else {
        return Ok(());
    };

    let tmp = tempfile::TempDir::new_in(repo_path.join("tmp")).map_err(internal_error)?;
    let (scratch_path, offline_path) = (tmp.path().join("repo"), tmp.path().join("delta"));
    link_parts(
        &delta_path,
        &offline_path,
        superblock.child_value(6).n_children(),
    )?;
    let no_fallbacks = glib::Variant::array_from_iter_with_type(
        glib::VariantTy::new("(yaytt)").unwrap(),
        Vec::<glib::Variant>::new(),
    );
    let offline_superblock = glib::Variant::tuple_from_iter(
        (0..7)
            .map(|i| superblock.child_value(i))
            .chain([no_fallbacks]),
    );
    fs::write(offline_path.join("superblock"), offline_superblock.data())
        .map_err(internal_error)?;

    let repo = open_repo(repo_path)?;
    let base_repo = repo
        .parent()
        .and_then(|parent| parent.path().path())
        .unwrap_or_else(|| repo_path.to_path_buf());
    let mut repo_arg = std::ffi::OsString::from("--repo=");
    repo_arg.push(&scratch_path);
    let mut steps: Vec<(&str, Vec<&std::ffi::OsStr>)> = vec![(
        "ostree init",
        vec!["init".as_ref(), "--mode=bare-user-only".as_ref()],
    )];
    if let Some(from) = &delta.from {
        steps.push((
            "ostree pull-local",
            vec!["pull-local".as_ref(), base_repo.as_os_str(), from.as_ref()],
        ));
    }
    steps.push((
        "ostree static-delta apply-offline",
        vec![
            "static-delta".as_ref(),
            "apply-offline".as_ref(),
            offline_path.as_os_str(),
        ],
    ));
    for (command, args) in steps {
        let output = std::process::Command::new("ostree")
            .arg(&repo_arg)
            .args(args)
            .output()
            .map_err(|e| OstreeError::ExecFailed(command.to_string(), e.to_string()))?;
        result_from_output(output, command)?;
    }

    let scratch = open_repo(&scratch_path)?;
    let (parts, fallbacks) = delta_objects(&superblock);
    let reachable = reachable_objects(&repo, &delta.to)?;
    for object in parts.iter().chain(reachable.difference(&fallbacks)) {
        let present = scratch
            .has_object(
                object.object_type(),
                object.checksum(),
                gio::Cancellable::NONE,
            )
            .map_err(internal_error)?;
        if !present {
            return Err(OstreeError::InternalError(format!(
                "Delta {delta} lacks {:?} {}",
                object.object_type(),
                object.checksum()
            )));
        }
    }
    Ok(())
}

pub async fn generate_delta_async(repo_path: &Path, delta: &Delta) -> Result<(), OstreeError> {
    let command = "flatpak build-update-repo";
    let mut cmd = Command::new("flatpak");

    cmd.arg("build-update-repo")
        .arg("--generate-static-delta-to")
        .arg(delta.to.clone());

    if let Some(ref from) = delta.from {
        cmd.arg("--generate-static-delta-from").arg(from.clone());
    };

    cmd.arg(repo_path);
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    log::info!("Generating delta {}", delta);
    let child = cmd
        .spawn()
        .map_err(|e| OstreeError::ExecFailed(command.to_string(), e.to_string()))?;
    let output = timeout(Duration::from_secs(3600), child.wait_with_output())
        .await
        .map_err(|_| {
            OstreeError::CommandFailed(
                command.to_string(),
                format!("Timed out after 3600 seconds while generating delta {delta}"),
            )
        })?
        .map_err(|e| OstreeError::ExecFailed(command.to_string(), e.to_string()))?;
    result_from_output(output, command)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ostree(repo: &Path, args: &[&str]) -> String {
        let output = std::process::Command::new("ostree")
            .arg(format!("--repo={}", repo.display()))
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap()
    }

    #[test]
    fn rekeyed_delta_pulls_rewritten_commit() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst, tree) = (
            dir.path().join("src"),
            dir.path().join("dst"),
            dir.path().join("tree"),
        );
        fs::create_dir_all(tree.join("files")).unwrap();
        fs::write(tree.join("files/big"), vec![7u8; 2_000_000]).unwrap();
        fs::write(tree.join("files/small"), "small").unwrap();
        let ref_name = "app/org.test.App/x86_64/stable";
        ostree(&src, &["init", "--mode=archive"]);
        let tree_arg = format!("--tree=dir={}", tree.display());
        let old = ostree(
            &src,
            &[
                "commit",
                "--canonical-permissions",
                "-b",
                ref_name,
                &tree_arg,
            ],
        );
        let old = old.trim();
        ostree(
            &src,
            &[
                "static-delta",
                "generate",
                "--empty",
                "--min-fallback-size=1",
                &format!("--to={old}"),
            ],
        );

        validate_delta(&src, &Delta::new(None, old)).unwrap();

        fs::write(tree.join("files/small"), "rewritten").unwrap();
        std::os::unix::fs::symlink("small", tree.join("files/link")).unwrap();
        let new = ostree(
            &src,
            &[
                "commit",
                "-b",
                ref_name,
                &tree_arg,
                "--canonical-permissions",
                "--add-metadata-string=xa.subsets=floss",
                "--add-detached-metadata-string=sig=x",
            ],
        );
        let new = new.trim();

        let new_delta_path = Delta::new(None, new).delta_path(&src).unwrap();
        fs::create_dir_all(new_delta_path.join("in-the-way")).unwrap();
        assert!(rekey_delta(&src, &src, &Delta::new(None, old), new).is_err());
        validate_delta(&src, &Delta::new(None, old)).unwrap();
        fs::remove_dir_all(&new_delta_path).unwrap();

        rekey_delta(&src, &src, &Delta::new(None, old), new).unwrap();
        validate_delta(&src, &Delta::new(None, new)).unwrap();
        ostree(&src, &["summary", "-u"]);

        assert!(ostree(&src, &["static-delta", "list"]).contains(new));
        assert!(ostree(&src, &["static-delta", "show", new])
            .contains(&format!("From <scratch>\nTo: {new}\n")));
        ostree(&dst, &["init", "--mode=bare-user-only"]);
        ostree(
            &dst,
            &[
                "remote",
                "add",
                "--no-gpg-verify",
                "origin",
                &format!("file://{}", src.display()),
            ],
        );
        let pull = ostree(
            &dst,
            &["pull", "--require-static-deltas", "origin", ref_name],
        );
        assert!(pull.contains("2 delta parts"), "{pull}");
        ostree(&dst, &["fsck"]);
        assert_eq!(
            ostree(&dst, &["rev-parse", &format!("origin:{ref_name}")]).trim(),
            new
        );
        assert!(ostree(&dst, &["show", new, "--print-detached-metadata-key=sig"]).contains("'x'"));

        let delta_path = Delta::new(None, new).delta_path(&src).unwrap();
        let superblock = load_superblock(&delta_path).unwrap().unwrap();
        let headers = superblock.child_value(6);
        let without_added_part = glib::Variant::tuple_from_iter((0..8).map(|i| match i {
            6 => glib::Variant::array_from_iter_with_type(
                headers.type_().element(),
                [headers.child_value(0)],
            ),
            _ => superblock.child_value(i),
        }));
        fs::write(delta_path.join("superblock"), without_added_part.data()).unwrap();
        assert!(validate_delta(&src, &Delta::new(None, new)).is_err());
    }

    #[test]
    fn rekeyed_update_delta_carries_only_new_objects() {
        let dir = tempfile::tempdir().unwrap();
        let (src, dst, tree) = (
            dir.path().join("src"),
            dir.path().join("dst"),
            dir.path().join("tree"),
        );
        fs::create_dir_all(tree.join("files")).unwrap();
        fs::write(tree.join("files/big"), vec![7u8; 2_000_000]).unwrap();
        fs::write(tree.join("files/small"), "small").unwrap();
        let ref_name = "app/org.test.App/x86_64/stable";
        let tree_arg = format!("--tree=dir={}", tree.display());
        let commit = |extra: &[&str]| {
            let mut args = vec![
                "commit",
                "--canonical-permissions",
                "-b",
                ref_name,
                &tree_arg,
            ];
            args.extend(extra);
            ostree(&src, &args).trim().to_string()
        };
        ostree(&src, &["init", "--mode=archive"]);
        let base = commit(&[]);
        fs::write(tree.join("files/small"), "changed").unwrap();
        let old = commit(&[]);
        ostree(
            &src,
            &[
                "static-delta",
                "generate",
                "--min-fallback-size=1",
                &format!("--from={base}"),
                &format!("--to={old}"),
            ],
        );
        fs::write(tree.join("files/extra"), vec![1u8; 100_000]).unwrap();
        let new = commit(&["--add-metadata-string=xa.subsets=floss"]);

        rekey_delta(&src, &src, &Delta::new(Some(&base), &old), &new).unwrap();

        let superblock = load_superblock(&Delta::new(Some(&base), &new).delta_path(&src).unwrap())
            .unwrap()
            .unwrap();
        let headers = superblock.child_value(6);
        assert_eq!(headers.n_children(), 2);
        assert!(headers.child_value(1).child_value(3).get::<u64>().unwrap() < 1_000_000);

        ostree(&src, &["summary", "-u"]);
        ostree(&dst, &["init", "--mode=bare-user-only"]);
        ostree(
            &dst,
            &[
                "remote",
                "add",
                "--no-gpg-verify",
                "origin",
                &format!("file://{}", src.display()),
            ],
        );
        ostree(
            &dst,
            &[
                "pull",
                "--disable-static-deltas",
                "origin",
                &format!("{ref_name}@{base}"),
            ],
        );
        let pull = ostree(
            &dst,
            &["pull", "--require-static-deltas", "origin", ref_name],
        );
        assert!(pull.contains("2 delta parts"), "{pull}");
        ostree(&dst, &["fsck"]);
        assert_eq!(
            ostree(&dst, &["rev-parse", &format!("origin:{ref_name}")]).trim(),
            new
        );
    }

    #[test]
    fn validates_update_delta_with_base_in_parent_repo() {
        let dir = tempfile::tempdir().unwrap();
        let (main, build, tree) = (
            dir.path().join("main"),
            dir.path().join("build"),
            dir.path().join("tree"),
        );
        fs::create_dir_all(tree.join("files")).unwrap();
        fs::write(tree.join("files/big"), vec![7u8; 2_000_000]).unwrap();
        fs::write(tree.join("files/small"), "small").unwrap();
        let tree_arg = format!("--tree=dir={}", tree.display());
        let commit = || {
            ostree(
                &main,
                &[
                    "commit",
                    "--canonical-permissions",
                    "-b",
                    "app/org.test.App/x86_64/stable",
                    &tree_arg,
                ],
            )
            .trim()
            .to_string()
        };
        ostree(&main, &["init", "--mode=archive"]);
        let base = commit();
        fs::write(tree.join("files/small"), "changed").unwrap();
        let new = commit();
        ostree(
            &main,
            &[
                "static-delta",
                "generate",
                "--min-fallback-size=1",
                &format!("--from={base}"),
                &format!("--to={new}"),
            ],
        );

        ostree(&build, &["init", "--mode=archive"]);
        ostree(
            &build,
            &["config", "set", "core.parent", main.to_str().unwrap()],
        );
        let delta = Delta::new(Some(&base), &new);
        let delta_path = delta.delta_path(&build).unwrap();
        fs::create_dir_all(delta_path.parent().unwrap()).unwrap();
        let copied = std::process::Command::new("cp")
            .arg("-a")
            .arg(delta.delta_path(&main).unwrap())
            .arg(&delta_path)
            .status()
            .unwrap();
        assert!(copied.success());

        validate_delta(&build, &delta).unwrap();

        let superblock = load_superblock(&delta_path).unwrap().unwrap();
        let headers = superblock.child_value(6);
        let without_parts = glib::Variant::tuple_from_iter((0..8).map(|i| match i {
            6 => glib::Variant::array_from_iter_with_type(
                headers.type_().element(),
                Vec::<glib::Variant>::new(),
            ),
            _ => superblock.child_value(i),
        }));
        fs::write(delta_path.join("superblock"), without_parts.data()).unwrap();
        assert!(validate_delta(&build, &delta).is_err());
    }

    #[test]
    fn rekey_without_delta_is_noop() {
        let dir = tempfile::tempdir().unwrap();
        ostree(dir.path(), &["init", "--mode=archive"]);
        rekey_delta(
            dir.path(),
            dir.path(),
            &Delta::new(None, &"a".repeat(64)),
            &"b".repeat(64),
        )
        .unwrap();
        validate_delta(dir.path(), &Delta::new(None, &"b".repeat(64))).unwrap();
        assert!(list_deltas(dir.path()).is_empty());
    }
}
