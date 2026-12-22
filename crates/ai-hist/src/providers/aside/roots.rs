//! Aside keeps one data directory per local account under `~/.aside/u`
//! (`%USERPROFILE%\.aside\u` on Windows). The provider is off by default:
//! environment discovery needs `AI_HIST_ASIDE=1`, and an embedder may name
//! the root explicitly instead.
use super::*;
use std::ffi::OsString;

pub(super) const OPT_IN: &str = "AI_HIST_ASIDE";

pub(super) fn resolve_with(
    home: &Path,
    use_env: bool,
    env: impl Fn(&str) -> Option<OsString>,
) -> ResolvedProviderRoots {
    let root = home.join(".aside").join("u");
    let enabled = use_env && env(OPT_IN).as_deref() == Some(std::ffi::OsStr::new("1"));
    ResolvedProviderRoots {
        paths: if enabled { vec![root.clone()] } else { vec![] },
        default_root: Some(root),
        error: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn off_unless_the_environment_opts_in() {
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join(".aside/u");
        let on =
            |value: &'static str| move |key: &str| (key == OPT_IN).then(|| OsString::from(value));
        assert!(resolve_with(home.path(), true, |_| None).paths.is_empty());
        assert!(resolve_with(home.path(), true, on("0")).paths.is_empty());
        assert_eq!(
            resolve_with(home.path(), true, on("1")).paths,
            vec![root.clone()]
        );
        // An explicit home never reads the host environment.
        assert!(
            resolve_with(home.path(), false, |_| panic!("read host env"))
                .paths
                .is_empty()
        );
        assert_eq!(
            resolve_with(home.path(), false, |_| None).default_root,
            Some(root)
        );
    }
}
