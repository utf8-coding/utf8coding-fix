// SPDX-FileCopyrightText: 2024 blinry <mail@blinry.org>
// SPDX-FileCopyrightText: 2024 zormit <nt4u@kpvn.de>
// SPDX-FileCopyrightText: 2026 Caleb Maclennan <caleb@alerque.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

use std::path::{self, Path, PathBuf};

use anyhow::Context;
use anyhow::bail;
use automerge::Prop;
use derive_more::{AsRef, Deref, Display};
use serde::{Deserialize, Serialize};
use url::Url;

/// Paths like these are guaranteed to be absolute.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Eq, Hash, Deref, AsRef, Display)]
#[as_ref(Path)]
#[display("'{}'", self.0.display())]
#[must_use]
pub struct AbsolutePath(PathBuf);

impl AbsolutePath {
    pub fn from_parts(base: &Path, relative_path: &RelativePath) -> Result<Self, anyhow::Error> {
        let path = base.join(relative_path);
        Self::try_from(path)
    }

    pub fn to_file_uri(&self) -> FileUri {
        FileUri(
            Url::from_file_path(&self.0)
                .expect("absolute file path")
                .into(),
        )
    }
}

impl TryFrom<PathBuf> for AbsolutePath {
    type Error = anyhow::Error;

    fn try_from(path: PathBuf) -> Result<Self, Self::Error> {
        if !path.is_absolute() {
            bail!("Path '{}' is not absolute", path.display());
        }

        Ok(Self(path))
    }
}

impl TryFrom<&str> for AbsolutePath {
    type Error = anyhow::Error;

    fn try_from(path: &str) -> Result<Self, Self::Error> {
        Path::new(&path).to_path_buf().try_into()
    }
}

/// Paths like these are relative to the shared directory.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Eq, Hash, Deref, AsRef, Display)]
#[as_ref(Path)]
#[display("'{}'", self.0.display())]
#[must_use]
pub struct RelativePath(PathBuf);

impl RelativePath {
    // TODO: This doesn't check the parameter in any way. Should it?
    pub fn new(path: &str) -> Self {
        Self(path.into())
    }

    #[cfg(windows)]
    pub(crate) fn validate_windows(&self) -> anyhow::Result<()> {
        for part in self.iter() {
            let name = part.to_str().context("invalid Windows filename")?;
            let stem = name
                .split('.')
                .next()
                .unwrap()
                .trim_end()
                .to_ascii_uppercase();
            if name.contains([':', '<', '>', '"', '|', '?', '*'])
                || name.ends_with([' ', '.'])
                || name.eq_ignore_ascii_case(".teamtype")
                || matches!(stem.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                || ((stem.starts_with("COM") || stem.starts_with("LPT"))
                    && stem.len() == 4
                    && stem.as_bytes()[3].is_ascii_digit())
            {
                bail!("Unsupported Windows project path {self}");
            }
        }
        Ok(())
    }

    pub fn try_from_absolute(base_dir: &Path, path: &AbsolutePath) -> Result<Self, anyhow::Error> {
        let shared_dir = path::absolute(base_dir).with_context(|| {
            format!(
                "Failed to get absolute path for shared directory '{}'",
                base_dir.display()
            )
        })?;
        #[cfg(windows)]
        let canonical = crate::sandbox::check_inside_base_dir_and_canonicalize(&shared_dir, path)?;
        #[cfg(windows)]
        let (path, shared_dir) = (&canonical, shared_dir.canonicalize()?);
        let relative_path = path.strip_prefix(&shared_dir).with_context(|| {
            format!(
                "The path '{}' is not in the shared directory '{}'. Your plugin probably doesn't support opening files from multiple Teamtype directories.",
                path.display(), shared_dir.display()
            )
        })?;

        if relative_path.iter().count() == 0 {
            bail!("base_dir was equal to path when computing relative path");
        }

        #[cfg(windows)]
        {
            // Keep both Automerge keys and postcard cursor messages in the peer's slash format.
            let path = Self::new(&relative_path.to_string_lossy().replace('\\', "/"));
            path.validate_windows()?;
            Ok(path)
        }
        #[cfg(unix)]
        Ok(Self(relative_path.to_path_buf()))
    }

    pub fn try_from_path(base_dir: &Path, path: &Path) -> Result<Self, anyhow::Error> {
        let absolute_path = AbsolutePath::try_from(path.to_path_buf())?;
        Self::try_from_absolute(base_dir, &absolute_path)
    }
}

impl From<&RelativePath> for Prop {
    fn from(val: &RelativePath) -> Self {
        let name = val.0.display().to_string();
        #[cfg(windows)]
        let name = name.replace('\\', "/");
        Self::Map(name)
    }
}

// TODO: Wrap the newtype around url::Url instead?
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deref)]
#[must_use]
pub struct FileUri(String);

impl FileUri {
    pub fn to_absolute_path(&self) -> AbsolutePath {
        Self::parse_path(self).expect("validated local file URI")
    }

    fn parse_path(uri: &str) -> anyhow::Result<AbsolutePath> {
        #[cfg(windows)]
        let uri = if uri.as_bytes().get(8).is_some_and(u8::is_ascii_alphabetic)
            && uri
                .get(9..12)
                .is_some_and(|s| s.eq_ignore_ascii_case("%3a"))
        {
            std::borrow::Cow::Owned(format!("{}:{}", &uri[..9], &uri[12..]))
        } else {
            std::borrow::Cow::Borrowed(uri)
        };
        let url = Url::parse(uri.as_ref())?;
        AbsolutePath::try_from(
            url.to_file_path()
                .map_err(|()| anyhow::anyhow!("Invalid local file URI"))?,
        )
    }
}

impl TryFrom<String> for FileUri {
    type Error = anyhow::Error;

    fn try_from(string: String) -> Result<Self, Self::Error> {
        // TODO: Could be written simpler?
        if string.starts_with("file:///") {
            let _ = Self::parse_path(&string)?;
            Ok(Self(Url::parse(&string)?.to_string()))
        } else {
            bail!("File URI '{string}' does not start with 'file:///'");
        }
    }
}

#[cfg(all(test, windows))]
#[test]
fn windows_editor_and_peer_paths() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("sub").join("论文 #1.txt");
    let absolute = AbsolutePath::try_from(file).unwrap();
    assert_eq!(absolute.to_file_uri().to_absolute_path(), absolute);
    let relative = RelativePath::try_from_absolute(dir.path(), &absolute).unwrap();
    assert_eq!(Prop::from(&relative), Prop::Map("sub/论文 #1.txt".into()));
    assert!(FileUri::try_from("file:///no-drive".to_string()).is_err());
    for path in [
        ".TEAMTYPE/config",
        "dir/name:stream",
        "nul.txt",
        "sub/file.",
    ] {
        assert!(RelativePath::new(path).validate_windows().is_err());
    }
}

#[cfg(all(test, unix))]
mod test {
    use super::*;

    #[test]
    fn test_file_path_for_uri_fails_not_absolute() {
        assert!(AbsolutePath::try_from("this/is/absolutely/not/absolute").is_err());
    }

    #[test]
    fn test_file_path_for_uri_fails_not_within_base_dir() {
        let base_dir = Path::new("/an/absolute/path");
        let path = AbsolutePath::try_from("/a/very/different/path").unwrap();

        assert!(RelativePath::try_from_absolute(base_dir, &path,).is_err());
    }

    #[test]
    fn test_file_path_for_uri_fails_not_within_base_dir_suffix() {
        let base_dir = Path::new("/an/absolute/path");
        let path = AbsolutePath::try_from("/an/absolute/path2/file").unwrap();

        assert!(RelativePath::try_from_absolute(base_dir, &path,).is_err());
    }

    #[test]
    fn test_file_path_for_uri_fails_only_base_dir() {
        let base_dir = Path::new("/an/absolute/path");
        let path = AbsolutePath::try_from("/an/absolute/path").unwrap();

        assert!(RelativePath::try_from_absolute(base_dir, &path,).is_err());
    }

    #[test]
    fn test_file_path_for_uri_works() {
        let base_dir = Path::new("/an/absolute/path");

        let file_paths = vec!["file1", "sub/file3", "sub"];
        for &expected in &file_paths {
            let uri =
                FileUri::try_from(format!("file://{}/{}", base_dir.display(), expected)).unwrap();
            let absolute_path = uri.to_absolute_path();
            let relative_path = RelativePath::try_from_absolute(base_dir, &absolute_path).unwrap();

            assert_eq!(RelativePath::new(expected), relative_path);
        }
    }

    #[test]
    fn test_uri_encoding_works_with_spaces() {
        let uri = FileUri::try_from("file:///a/b/file with spaces".to_string()).unwrap();
        assert_eq!("file:///a/b/file%20with%20spaces", uri.0);
    }

    #[test]
    fn test_uri_decoding_works_with_spaces() {
        let uri = FileUri::try_from("file:///a/b/file with spaces".to_string()).unwrap();
        let absolute_path = AbsolutePath::try_from("/a/b/file with spaces").unwrap();
        assert_eq!(absolute_path, uri.to_absolute_path());
    }
}
