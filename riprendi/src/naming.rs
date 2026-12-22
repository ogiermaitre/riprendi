//! Local file names derived from URLs.

use percent_encoding::percent_decode_str;
use reqwest::Url;

/// Name used when the URL gives none (`https://host/`, `https://host/dir/`), as wget does.
pub const DEFAULT_FILE_NAME: &str = "index.html";

/// Returns the local file name for `url`: the last segment of its path, percent-decoded.
///
/// The query string and the fragment are ignored, so `https://host/file.gz?token=x` gives
/// `file.gz`. A segment that would decode to an unsafe name (one containing a path separator
/// or NUL, `.`, `..`, or invalid UTF-8) is kept as written in the URL (`a%2Fb`): the name can
/// never point outside the output directory. An empty segment or an unparsable URL gives
/// [`DEFAULT_FILE_NAME`].
///
/// On Windows, what the system does not allow in a name is changed: `a:b` gives `a%3Ab`, and a
/// device name gets an underscore (`NUL.txt` gives `_NUL.txt`).
pub fn file_name_from_url(url: &str) -> String {
    let Ok(parsed) = Url::parse(url) else {
        return DEFAULT_FILE_NAME.to_string();
    };
    // The parser has already resolved `.` and `..` segments, including encoded ones.
    let raw = parsed
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .unwrap_or("");

    let name = match percent_decode_str(raw).decode_utf8() {
        Ok(decoded) if is_safe_file_name(&decoded) => decoded.into_owned(),
        _ if is_safe_file_name(raw) => raw.to_string(),
        _ => DEFAULT_FILE_NAME.to_string(),
    };
    if cfg!(windows) {
        windows_file_name(&name)
    } else {
        name
    }
}

/// `name`, changed where Windows would refuse it or take it for something else than a file of the
/// output directory: `C:x` is a path on another drive, `a:b` a stream of the file `a`, `NUL` a
/// device whatever its extension, and trailing dots and spaces are dropped.
///
/// The characters are percent-encoded, as they would be in a URL.
fn windows_file_name(name: &str) -> String {
    let kept = name.trim_end_matches(['.', ' ']).len();
    let mut safe = String::with_capacity(name.len());
    for (i, c) in name.char_indices() {
        if i >= kept || c.is_ascii_control() || r#"<>:"|?*"#.contains(c) {
            // Only ASCII gets here.
            safe.push_str(&format!("%{:02X}", c as u32));
        } else {
            safe.push(c);
        }
    }
    if is_windows_device(name) {
        safe.insert(0, '_');
    }
    safe
}

/// Whether Windows takes `name` for a device: a reserved name, in any case, alone or before the
/// first dot.
fn is_windows_device(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or(name).trim_end();
    let stem = stem.to_ascii_uppercase();
    if ["CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$"].contains(&stem.as_str()) {
        return true;
    }
    // Windows reads the superscript digits as digits here.
    ["COM", "LPT"].iter().any(|port| {
        stem.strip_prefix(port).is_some_and(|number| {
            let mut chars = number.chars();
            matches!(
                (chars.next(), chars.next()),
                (Some('1'..='9' | '¹' | '²' | '³'), None)
            )
        })
    })
}

/// A single, non-empty path component that cannot climb out of its directory.
fn is_safe_file_name(name: &str) -> bool {
    !name.is_empty() && name != "." && name != ".." && !name.contains(['/', '\\', '\0'])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_name() {
        assert_eq!(file_name_from_url("https://h/dir/file.gz"), "file.gz");
    }

    #[test]
    fn query_and_fragment_are_dropped() {
        assert_eq!(
            file_name_from_url("https://h/file.gz?token=x&a=b"),
            "file.gz"
        );
        assert_eq!(file_name_from_url("https://h/file.gz#part"), "file.gz");
    }

    #[test]
    fn percent_encoded_name_is_decoded() {
        assert_eq!(file_name_from_url("https://h/my%20file.txt"), "my file.txt");
        assert_eq!(file_name_from_url("https://h/caf%C3%A9.csv"), "café.csv");
    }

    #[test]
    fn empty_segment_gives_default() {
        assert_eq!(file_name_from_url("https://h"), DEFAULT_FILE_NAME);
        assert_eq!(file_name_from_url("https://h/"), DEFAULT_FILE_NAME);
        assert_eq!(file_name_from_url("https://h/dir/"), DEFAULT_FILE_NAME);
        assert_eq!(file_name_from_url("https://h/dir/?q=1"), DEFAULT_FILE_NAME);
    }

    #[test]
    fn unparsable_url_gives_default() {
        assert_eq!(file_name_from_url("not a url"), DEFAULT_FILE_NAME);
    }

    #[test]
    fn dot_segments_never_become_the_name() {
        assert_eq!(file_name_from_url("https://h/dir/.."), DEFAULT_FILE_NAME);
        assert_eq!(
            file_name_from_url("https://h/dir/%2e%2e"),
            DEFAULT_FILE_NAME
        );
        assert_eq!(file_name_from_url("https://h/dir/."), DEFAULT_FILE_NAME);
    }

    #[test]
    fn encoded_separators_stay_encoded() {
        assert_eq!(file_name_from_url("https://h/a%2Fb"), "a%2Fb");
        assert_eq!(file_name_from_url("https://h/a%5Cb"), "a%5Cb");
        assert_eq!(
            file_name_from_url("https://h/..%2F..%2Fetc"),
            "..%2F..%2Fetc"
        );
        assert_eq!(file_name_from_url("https://h/a%00b"), "a%00b");
    }

    #[test]
    fn windows_names() {
        for (name, expected) in [
            ("file.gz", "file.gz"),
            ("café 1.csv", "café 1.csv"),
            ("C:x", "C%3Ax"),
            ("a:b", "a%3Ab"),
            ("what?<x>|\"*\n", "what%3F%3Cx%3E%7C%22%2A%0A"),
            ("name. .", "name%2E%20%2E"),
            ("NUL", "_NUL"),
            ("nul.tar.gz", "_nul.tar.gz"),
            ("NUL .txt", "_NUL .txt"),
            ("com1.log", "_com1.log"),
            ("LPT².txt", "_LPT².txt"),
            ("COM", "COM"),
            ("COM10", "COM10"),
            ("console.txt", "console.txt"),
        ] {
            assert_eq!(windows_file_name(name), expected);
        }
    }

    #[test]
    fn a_colon_is_encoded_on_windows_only() {
        let expected = if cfg!(windows) { "a%3Ab" } else { "a:b" };
        assert_eq!(file_name_from_url("https://h/a:b"), expected);
        assert_eq!(file_name_from_url("https://h/a%3Ab"), expected);
    }

    #[test]
    fn invalid_utf8_stays_encoded() {
        assert_eq!(file_name_from_url("https://h/bad%FF.bin"), "bad%FF.bin");
    }
}
