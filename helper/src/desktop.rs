//! Where the desktop app around this helper keeps its browser, told to every
//! command: the agent's browser on this Mac lives in that app, and a command
//! finds it through the helper's folder, or starts the app when it is closed.
//! A helper run on its own, outside an app bundle, names only the folder.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// A command's variables, named and valued as `Command::envs` takes them.
pub type Vars = Vec<(&'static str, OsString)>;

/// The variables every command run for the folder `dir` gets.
pub fn vars(dir: &Path) -> Vars {
    vars_for(dir, std::env::current_exe().ok().as_deref())
}

fn vars_for(dir: &Path, executable: Option<&Path>) -> Vars {
    let mut vars = vec![("LANGALPHA_HELPER_DIR", dir.as_os_str().to_owned())];
    if let Some(app) = executable.and_then(bundle_of) {
        vars.push(("LANGALPHA_DESKTOP_APP", app.into_os_string()));
    }
    vars
}

/// The `.app` an executable at `<X>.app/Contents/MacOS/<name>` belongs to.
fn bundle_of(executable: &Path) -> Option<PathBuf> {
    let macos = executable.parent()?;
    let contents = macos.parent()?;
    let app = contents.parent()?;
    let named = |path: &Path, name: &str| path.file_name().is_some_and(|n| n == name);
    let is_app = app.extension().is_some_and(|e| e == "app");
    (named(macos, "MacOS") && named(contents, "Contents") && is_app).then(|| app.to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_helper_in_an_app_names_the_app_and_its_folder() {
        let vars = vars_for(
            Path::new("/Users/a/Library/Application Support/LangAlpha/helper"),
            Some(Path::new(
                "/Applications/LangAlpha.app/Contents/MacOS/langalpha-helper",
            )),
        );
        assert_eq!(
            vars,
            vec![
                (
                    "LANGALPHA_HELPER_DIR",
                    OsString::from("/Users/a/Library/Application Support/LangAlpha/helper")
                ),
                (
                    "LANGALPHA_DESKTOP_APP",
                    OsString::from("/Applications/LangAlpha.app")
                ),
            ]
        );
    }

    #[test]
    fn a_helper_outside_an_app_names_only_its_folder() {
        for executable in [
            "/usr/local/bin/langalpha-helper",
            "/opt/X/Contents/MacOS/langalpha-helper",
        ] {
            let vars = vars_for(Path::new("/tmp/h"), Some(Path::new(executable)));
            assert_eq!(
                vars,
                vec![("LANGALPHA_HELPER_DIR", OsString::from("/tmp/h"))]
            );
        }
    }
}
