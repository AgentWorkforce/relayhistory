//! Aside keeps one data directory per local account under `~/.aside/u`
//! (`%USERPROFILE%\.aside\u` on Windows), or under `$ASIDE_HOME/u` when Aside
//! runs with that override. The provider is off by default: environment
//! discovery needs `AI_HIST_ASIDE=1`, and an embedder may name the root
//! explicitly instead.
use super::*;
use std::ffi::OsString;

pub(super) const OPT_IN: &str = "AI_HIST_ASIDE";
/// Aside's own home override. Only an absolute path is honoured: Aside
/// resolves a relative one against its own working directory, which is not
/// knowable here, and it does not expand `~`. It selects where to scan only;
/// `~/.aside/u` stays the default root, so a database keeps the same task IDs
/// whether it is reached through `ASIDE_HOME` or an explicit root.
pub(super) const HOME_OVERRIDE: &str = "ASIDE_HOME";

pub(super) fn resolve_with(
    home: &Path,
    use_env: bool,
    env: impl Fn(&str) -> Option<OsString>,
) -> ResolvedProviderRoots {
    let default_home = home.join(".aside");
    let default_root = default_home.join("u");
    let enabled = use_env && env(OPT_IN).as_deref() == Some(std::ffi::OsStr::new("1"));
    // Without the opt-in nothing is scanned, so the override is not even read.
    let scan = || {
        env(HOME_OVERRIDE)
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            // Another spelling of the default home (a symlink, or different
            // case on a case-insensitive volume) keeps the default root and
            // its IDs.
            .filter(|aside_home| !same_directory(aside_home, &default_home))
            .map_or_else(|| default_root.clone(), |aside_home| aside_home.join("u"))
    };
    ResolvedProviderRoots {
        paths: if enabled { vec![scan()] } else { vec![] },
        default_root: Some(default_root),
        error: None,
    }
}

fn same_directory(a: &Path, b: &Path) -> bool {
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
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

    #[test]
    fn an_absolute_aside_home_moves_the_account_root() {
        let isolated = tempfile::tempdir().unwrap();
        let home = isolated.path().join("home");
        let custom = isolated.path().join("custom-aside");
        let env = |aside_home: OsString, opt_in: bool| {
            move |key: &str| match key {
                HOME_OVERRIDE => Some(aside_home.clone()),
                OPT_IN if opt_in => Some(OsString::from("1")),
                _ => None,
            }
        };
        let resolved = resolve_with(&home, true, env(custom.clone().into(), true));
        assert_eq!(resolved.paths, vec![custom.join("u")]);
        // The override chooses where to scan, never the identity root.
        assert_eq!(resolved.default_root, Some(home.join(".aside/u")));
        // The override names where Aside lives; it never opts in on its own,
        // and without the opt-in it is not even read.
        let resolved = resolve_with(&home, true, env(custom.clone().into(), false));
        assert!(resolved.paths.is_empty());
        let resolved = resolve_with(&home, true, |key| {
            assert_ne!(key, HOME_OVERRIDE, "read ASIDE_HOME without the opt-in");
            None
        });
        assert!(resolved.paths.is_empty());
        // Blank, relative and `~` values fall back to the default home.
        for ignored in ["", "relative/aside", "~/aside"] {
            let resolved = resolve_with(&home, true, env(ignored.into(), true));
            assert_eq!(resolved.paths, vec![home.join(".aside/u")], "{ignored:?}");
        }
        // An explicit home ignores the override as well as the opt-in.
        let resolved = resolve_with(&home, false, |_| panic!("read host env"));
        assert_eq!(resolved.default_root, Some(home.join(".aside/u")));
    }

    #[cfg(unix)]
    #[test]
    fn an_alias_of_the_default_home_keeps_the_default_root() {
        let isolated = tempfile::tempdir().unwrap();
        let home = isolated.path().join("home");
        std::fs::create_dir_all(home.join(".aside/u/0")).unwrap();
        let alias = isolated.path().join("aside-alias");
        std::os::unix::fs::symlink(home.join(".aside"), &alias).unwrap();
        for spelling in [alias, home.join(".aside/u/..")] {
            let resolved = resolve_with(&home, true, |key| match key {
                HOME_OVERRIDE => Some(spelling.clone().into()),
                OPT_IN => Some("1".into()),
                _ => None,
            });
            assert_eq!(resolved.paths, vec![home.join(".aside/u")], "{spelling:?}");
        }
    }
}
