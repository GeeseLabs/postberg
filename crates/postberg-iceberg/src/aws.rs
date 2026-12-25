// Copyright 2026 Yu Lei <leiysky@outlook.com>
//
// Licensed under the Goose Community License 1.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository.
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! AWS Signature Version 4 for replayable, in-memory HTTP requests.
use std::fmt::Write;

use exn::OptionExt;
use exn::ResultExt;
use hmac::Hmac;
use hmac::KeyInit;
use hmac::Mac;
use jiff::Timestamp;
use reqwest::Url;
use reqwest::blocking::Request;
use reqwest::header::AUTHORIZATION;
use reqwest::header::HOST;
use reqwest::header::HeaderValue;
use sha2::Digest;
use sha2::Sha256;

use crate::AwsCredentials;
use crate::IcebergError;
use crate::Result;

pub(crate) fn encode(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for b in value.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(char::from(b));
        } else {
            write!(out, "%{b:02X}").unwrap();
        }
    }
    out
}

fn canonical_uri(url: &Url, service: &str) -> String {
    // The URL already contains one layer of escaping, including %2F within
    // a REST catalog prefix. Only S3 signs the wire path verbatim.
    if service == "s3" {
        url.path().into()
    } else {
        url.path()
            .split('/')
            .map(encode)
            .collect::<Vec<_>>()
            .join("/")
    }
}

fn canonical_query(url: &Url) -> String {
    let mut pairs: Vec<_> = url
        .query_pairs()
        .map(|(k, v)| (encode(&k), encode(&v)))
        .collect();
    pairs.sort_unstable();
    pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn hmac(key: &[u8], value: &str) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(value.as_bytes());
    mac.finalize().into_bytes().into()
}

pub(crate) fn sign(
    req: &mut Request,
    creds: &AwsCredentials,
    region: &str,
    service: &str,
) -> Result<()> {
    sign_at(req, creds, region, service, &signing_time(Timestamp::now()))
}

fn sign_at(
    req: &mut Request,
    creds: &AwsCredentials,
    region: &str,
    service: &str,
    time: &str,
) -> Result<()> {
    let date = &time[..8];
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let payload = match req.body() {
        Some(b) => b
            .as_bytes()
            .ok_or_raise(|| IcebergError::new("cannot sign streaming body"))?,
        None => &[],
    };
    let digest = hex::encode(Sha256::digest(payload));
    let mut host = req
        .url()
        .host_str()
        .ok_or_raise(|| IcebergError::new("missing AWS host"))?
        .to_owned();
    if let Some(port) = req.url().port() {
        write!(host, ":{port}").or_raise(|| IcebergError::new("formatting failed"))?;
    }
    let headers = req.headers_mut();
    headers.insert(
        HOST,
        host.parse::<HeaderValue>()
            .or_raise(|| IcebergError::new("invalid HTTP header"))?,
    );
    headers.insert(
        "x-amz-date",
        time.parse::<HeaderValue>()
            .or_raise(|| IcebergError::new("invalid HTTP header"))?,
    );
    headers.insert(
        "x-amz-content-sha256",
        digest
            .parse::<HeaderValue>()
            .or_raise(|| IcebergError::new("invalid HTTP header"))?,
    );
    if let Some(token) = &creds.session_token {
        let mut value =
            HeaderValue::from_str(token).or_raise(|| IcebergError::new("invalid HTTP header"))?;
        value.set_sensitive(true);
        headers.insert("x-amz-security-token", value);
    }
    let mut names: Vec<_> = headers.keys().map(|k| k.as_str()).collect();
    names.sort_unstable();
    let signed = names.join(";");
    let mut canonical = String::new();
    for name in names {
        let value = headers[name]
            .to_str()
            .or_raise(|| IcebergError::new("invalid header text"))?
            .split_ascii_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        writeln!(canonical, "{name}:{value}")
            .or_raise(|| IcebergError::new("formatting failed"))?;
    }
    let request = format!(
        "{}\n{}\n{}\n{canonical}\n{signed}\n{digest}",
        req.method(),
        canonical_uri(req.url(), service),
        canonical_query(req.url())
    );
    let hash = hex::encode(Sha256::digest(request));
    let to_sign = format!("AWS4-HMAC-SHA256\n{time}\n{scope}\n{hash}");
    let key = hmac(format!("AWS4{}", creds.secret_access_key).as_bytes(), date);
    let key = hmac(&key, region);
    let key = hmac(&key, service);
    let key = hmac(&key, "aws4_request");
    let signature = hex::encode(hmac(&key, &to_sign));
    let mut auth = HeaderValue::from_str(&format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
        creds.access_key_id
    ))
    .or_raise(|| IcebergError::new("invalid HTTP header"))?;
    auth.set_sensitive(true);
    req.headers_mut().insert(AUTHORIZATION, auth);
    Ok(())
}

#[cfg(test)]
mod tests {
    use reqwest::Method;

    use super::*;

    #[test]
    fn canonical_url_and_sts() -> Result<()> {
        let url = Url::parse(
            "https://example.org:8443/v1/arn%3Aaws%2Fbucket/ns%20a?z=2&warehouse=arn%3Aaws%2Fb&z=1&a=x+y",
        ).or_raise(|| IcebergError::new("invalid URL"))?;
        assert_eq!(
            canonical_query(&url),
            "a=x%20y&warehouse=arn%3Aaws%2Fb&z=1&z=2"
        );
        assert_eq!(canonical_uri(&url, "s3"), "/v1/arn%3Aaws%2Fbucket/ns%20a");
        let creds = AwsCredentials {
            access_key_id: "example".into(),
            secret_access_key: "secret".into(),
            session_token: Some("token+/=".into()),
            expiration_ms: None,
        };
        // Fixed signatures computed independently with Python hashlib/hmac.
        for (service, expected) in [
            (
                "s3",
                "4cce459be1fb69584ace97651d1400d4049a7fc8f536cdb73e3f92e2f1894de8",
            ),
            (
                "s3tables",
                "2ffb8427c033b6ff03854fe9dbdcf954c8d03c4db4a3d4d06b9ad744147741dc",
            ),
            (
                "glue",
                "2d090f819037a862358f2b5f999c478d7d90fe4c63a07105ec2daf2bded825e4",
            ),
        ] {
            if service != "s3" {
                assert_eq!(
                    canonical_uri(&url, service),
                    "/v1/arn%253Aaws%252Fbucket/ns%2520a"
                );
            }
            let mut r = Request::new(Method::GET, url.clone());
            sign_at(&mut r, &creds, "us-east-1", service, "20240101T000000Z")?;
            assert_eq!(r.headers()["x-amz-security-token"], "token+/=");
            assert_eq!(r.headers()[HOST], "example.org:8443");
            assert!(
                r.headers()[AUTHORIZATION]
                    .to_str()
                    .or_raise(|| IcebergError::new("invalid header text"))?
                    .ends_with(expected)
            );
            assert!(r.headers()[AUTHORIZATION].to_str().or_raise(|| IcebergError::new("invalid header text"))?.contains(&format!(
                "/{service}/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-security-token")));
        }
        Ok(())
    }
}

fn signing_time(now: Timestamp) -> String {
    now.strftime("%Y%m%dT%H%M%SZ").to_string()
}

#[test]
fn sigv4_utc_format() {
    let instant = "2026-01-01T01:02:03.456+08:00"
        .parse::<Timestamp>()
        .unwrap();
    assert_eq!(signing_time(instant), "20251231T170203Z");
}
