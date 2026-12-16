use axum::http::{HeaderValue, Uri};
use axum::response::Html;

#[derive(Clone)]
pub struct SourceOffer {
    revision: HeaderValue,
    link: HeaderValue,
}

impl SourceOffer {
    pub fn new(url: &str, revision: &str) -> Result<Self, &'static str> {
        let uri: Uri = url.parse().map_err(|_| "invalid source URL")?;
        if uri.scheme_str() != Some("https")
            || uri.host().is_none()
            || uri
                .authority()
                .is_some_and(|authority| authority.as_str().contains('@'))
            || url.contains(['<', '>', '"', '#', '\\'])
        {
            return Err("source URL must be an absolute HTTPS URL without user info");
        }
        if !matches!(revision.len(), 40 | 64)
            || !revision.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err("source revision must be a full Git object ID");
        }
        validate_build_revision(revision, option_env!("TELEMETRY_LINKED_SOURCE_REVISION"))?;
        let link = HeaderValue::from_str(&format!(
            "<{url}>; rel=\"https://www.gnu.org/licenses/agpl-3.0.html#section13\""
        ))
        .map_err(|_| "invalid source Link header")?;
        let revision = HeaderValue::from_str(revision).map_err(|_| "invalid source revision")?;
        Ok(Self {
            revision,
            link,
        })
    }

    pub fn page(&self) -> Html<String> {
        Html(format!(
            "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\">\
             <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
             <title>Telemetry server</title><style>\
             body {{ margin: 0; background: #f3f5f9; color: #172033; font: 16px/1.5 system-ui, sans-serif; }}\
             main {{ max-width: 38rem; margin: 10vh auto; padding: 2rem; background: white; \
             border: 1px solid #dce2ec; border-radius: 12px; }}\
             h1 {{ margin-top: 0; }} a {{ color: #2459b3; }}\
             code {{ overflow-wrap: anywhere; }}\
             @media (max-width: 44rem) {{ main {{ margin: 2rem 1rem; }} }}\
             </style></head><body><main><h1>Telemetry server</h1>\
             <p><a href=\"https://github.com/AmirSchwarz/telemetry_cargo/tree/{}\">View source on GitHub</a></p>\
             <p>Source revision <code>{}</code></p></main></body></html>",
            self.revision
                .to_str()
                .expect("validated hexadecimal revision"),
            self.revision
                .to_str()
                .expect("validated hexadecimal revision"),
        ))
    }

    pub fn add_headers(&self, headers: &mut axum::http::HeaderMap) {
        headers.append(axum::http::header::LINK, self.link.clone());
        headers.insert("x-telemetry-source-revision", self.revision.clone());
    }
}

fn validate_build_revision(configured: &str, built: Option<&str>) -> Result<(), &'static str> {
    if built.is_some_and(|revision| !revision.eq_ignore_ascii_case(configured)) {
        return Err("configured source revision does not match the binary build");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const REVISION: &str = "9215c6e87d9dcf2894b2e9ea525a50b4bf31f1fa";

    #[test]
    fn release_binary_source_offer_must_match_its_embedded_revision() {
        assert!(validate_build_revision(REVISION, Some(REVISION)).is_ok());
        assert!(validate_build_revision(REVISION, Some(&"a".repeat(40))).is_err());
        assert!(validate_build_revision(REVISION, None).is_ok());
    }

    #[test]
    fn source_metadata_is_safe_for_html_and_headers() {
        let offer = SourceOffer::new("https://example.test/source?a=1&b=2", REVISION).unwrap();
        assert!(offer.page().0.contains(&format!(
            "https://github.com/AmirSchwarz/telemetry_cargo/tree/{REVISION}"
        )));
        let mut headers = axum::http::HeaderMap::new();
        offer.add_headers(&mut headers);
        assert!(headers["link"].to_str().unwrap().contains("a=1&b=2"));
        assert_eq!(headers["x-telemetry-source-revision"], REVISION);
    }

    #[test]
    fn source_offer_requires_https_and_a_full_revision() {
        for url in [
            "http://example.test/source",
            "https://secret@example.test/source",
            "https://example.test/source>evil",
            "https://example.test/#other",
        ] {
            assert!(SourceOffer::new(url, REVISION).is_err());
        }
        assert!(SourceOffer::new("https://example.test/source", "9215c6e").is_err());
    }
}
