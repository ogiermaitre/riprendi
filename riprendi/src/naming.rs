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
pub fn file_name_from_url(url: &str) -> String {
    let Ok(parsed) = Url::parse(url) else {
        return DEFAULT_FILE_NAME.to_string();
    };
    // The parser has already resolved `.` and `..` segments, including encoded ones.
    let raw = parsed
        .path_segments()
        .and_then(|mut segments| segments.next_back())
        .unwrap_or("");

    match percent_decode_str(raw).decode_utf8() {
        Ok(decoded) if is_safe_file_name(&decoded) => decoded.into_owned(),
        _ if is_safe_file_name(raw) => raw.to_string(),
        _ => DEFAULT_FILE_NAME.to_string(),
    }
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
    fn invalid_utf8_stays_encoded() {
        assert_eq!(file_name_from_url("https://h/bad%FF.bin"), "bad%FF.bin");
    }
}
