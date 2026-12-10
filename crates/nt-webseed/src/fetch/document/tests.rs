use std::convert::Infallible;
use std::future::{pending, ready};
use std::net::Ipv4Addr;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use http_body_util::{BodyExt as _, Full, combinators::BoxBody};
use hyper::body::{Body, Frame};
use hyper::{
    Request, Response, StatusCode, body::Incoming, server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use reqwest::header;
use tokio::net::TcpListener;
use tokio::sync::Notify;

use super::*;
use crate::fetch::{AddressFilter, FetchConfig};

const MAGNET: &str = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";

type TestBody = BoxBody<Bytes, Infallible>;

struct StalledBody;

impl Body for StalledBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        Poll::Pending
    }
}

async fn serve<F, Fut>(service: F) -> Url
where
    F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Response<TestBody>> + Send + 'static,
{
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let service = Arc::new(service);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let service = Arc::clone(&service);
            tokio::spawn(async move {
                let service = service_fn(|request| {
                    let response = service(request);
                    async { Ok::<_, Infallible>(response.await) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(socket), service)
                    .await;
            });
        }
    });
    url
}

fn local_config() -> FetchConfig {
    FetchConfig {
        address_filter: AddressFilter::AllowLocal,
        ..FetchConfig::default()
    }
}

fn redirect(location: &str) -> Response<TestBody> {
    Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, location)
        .body(Full::new(Bytes::new()).boxed())
        .unwrap()
}

#[test]
fn classifies_magnet_locations() {
    let location = format!(" \t{}\t", MAGNET.replace("magnet:", "MagNet:"));
    assert_eq!(
        response::magnet_redirect(location.as_bytes()),
        Ok(Some(location.trim()))
    );
    assert_eq!(response::magnet_redirect(b"./file.torrent"), Ok(None));
    assert_eq!(
        response::magnet_redirect(b"magnet:?xt=invalid"),
        Err(ResponseError::InvalidLocation)
    );
}

#[test]
fn caps_declared_length_and_accumulated_chunks() {
    assert!(matches!(
        CappedBody::new(4, Some(5)),
        Err(ResponseError::BodyTooLarge)
    ));
    let mut body = CappedBody::new(4, None).unwrap();
    body.push(b"a").unwrap();
    body.push(b"bcd").unwrap();
    assert_eq!(body.push(b"e"), Err(ResponseError::BodyTooLarge));
    assert_eq!(body.finish(), "abcd");
}

#[tokio::test]
async fn rejects_oversized_declared_and_chunked_bodies() {
    let url = serve(|request| async move {
        if request.uri().path() == "/chunked" {
            Response::builder()
                .header(header::TRANSFER_ENCODING, "chunked")
                .body(
                    Full::new(Bytes::from_static(b"abcde"))
                        .with_trailers(ready(None))
                        .boxed(),
                )
                .unwrap()
        } else {
            Response::builder()
                .header(header::CONTENT_LENGTH, "5")
                .body(StalledBody.boxed())
                .unwrap()
        }
    })
    .await;
    let fetcher = Fetcher::new(local_config()).unwrap();

    for path in ["declared", "chunked"] {
        let result = fetcher
            .fetch_document(&url.join(path).unwrap(), DocumentRequest::new(4))
            .await;
        assert!(matches!(
            result,
            Err(FetchError::Response(ResponseError::BodyTooLarge))
        ));
    }
}

#[tokio::test]
async fn follows_five_redirects_and_rejects_the_sixth() {
    let url = serve(|request| async move {
        let hops = request.uri().path()[1..].parse::<u8>().unwrap();
        if hops == 0 {
            return Response::new(Full::new(Bytes::from_static(b"ok")).boxed());
        }
        redirect(&format!("/{}", hops - 1))
    })
    .await;
    let fetcher = Fetcher::new(FetchConfig {
        max_redirects: 20,
        ..local_config()
    })
    .unwrap();
    let result = fetcher
        .fetch_document(&url.join("5").unwrap(), DocumentRequest::new(2))
        .await;
    assert!(matches!(result, Ok(Document::Body(body)) if body == "ok"));
    let result = fetcher
        .fetch_document(&url.join("6").unwrap(), DocumentRequest::new(2))
        .await;
    assert!(matches!(
        result,
        Err(FetchError::Response(ResponseError::TooManyRedirects))
    ));
}

#[tokio::test]
async fn public_request_via_proxy_cannot_redirect_to_loopback() {
    let proxy = serve(|request| async move {
        assert_eq!(request.uri().host(), Some("8.8.8.8"));
        redirect("http://127.0.0.1/forbidden")
    })
    .await;
    let fetcher = Fetcher::with_proxy(
        local_config(),
        reqwest::Proxy::http(proxy.as_str()).unwrap(),
    )
    .unwrap();
    let url = Url::parse("http://8.8.8.8/start").unwrap();
    let result = fetcher.fetch_document(&url, DocumentRequest::new(4)).await;
    assert!(matches!(result, Err(FetchError::AddressBlocked)));
}

#[tokio::test]
async fn validates_terminal_magnets_and_http_redirects() {
    let url = serve(|request| async move {
        let location = match request.uri().path() {
            "/magnet" => MAGNET,
            "/invalid-magnet" => "MagNet:?xt=urn:btih:invalid",
            "/credentials" => "http://user:pass@127.0.0.1/",
            "/scheme" => "file:///example",
            _ => unreachable!(),
        };
        redirect(location)
    })
    .await;
    let fetcher = Fetcher::new(local_config()).unwrap();
    let result = fetcher
        .fetch_document(&url.join("magnet").unwrap(), DocumentRequest::new(4))
        .await;
    assert!(matches!(result, Ok(Document::MagnetRedirect(value)) if value == MAGNET));
    for path in ["invalid-magnet", "credentials", "scheme"] {
        let result = fetcher
            .fetch_document(&url.join(path).unwrap(), DocumentRequest::new(4))
            .await;
        assert!(matches!(
            result,
            Err(FetchError::Response(ResponseError::InvalidLocation))
        ));
    }
}

#[tokio::test]
async fn rejects_initial_credentials_schemes_and_invalid_cookies() {
    let fetcher = Fetcher::new(local_config()).unwrap();
    for url in ["http://user:pass@127.0.0.1/", "file:///example", MAGNET] {
        let result = fetcher
            .fetch_document(&Url::parse(url).unwrap(), DocumentRequest::new(4))
            .await;
        assert!(matches!(result, Err(FetchError::InvalidDocumentUrl)));
    }
    let url = Url::parse("http://127.0.0.1:1/").unwrap();
    for cookie in [
        HeaderValue::from_bytes(b"session=\xff").unwrap(),
        HeaderValue::from_bytes(b"session=\t").unwrap(),
        HeaderValue::from_bytes(&[b'a'; MAX_COOKIE_BYTES + 1]).unwrap(),
    ] {
        let mut opts = DocumentRequest::new(4);
        opts.cookie = Some(cookie);
        assert!(matches!(
            fetcher.fetch_document(&url, opts).await,
            Err(FetchError::InvalidCookie)
        ));
    }
}

#[tokio::test]
async fn cookie_survives_same_origin_and_stays_stripped_after_origin_change() {
    let return_location = Arc::new(std::sync::OnceLock::<Url>::new());
    let other = serve({
        let return_location = Arc::clone(&return_location);
        move |request| {
            let location = return_location.get().unwrap().clone();
            async move {
                assert!(!request.headers().contains_key(header::COOKIE));
                redirect(location.as_str())
            }
        }
    })
    .await;
    let original = serve(move |request| {
        let other = other.clone();
        async move {
            match request.uri().path() {
                "/" | "/same-origin" => {
                    assert_eq!(request.headers()[header::COOKIE], "session=value; a=b");
                    if request.uri().path() == "/" {
                        redirect("/same-origin")
                    } else {
                        redirect(other.as_str())
                    }
                }
                "/finish" => {
                    assert!(!request.headers().contains_key(header::COOKIE));
                    Response::new(Full::new(Bytes::from_static(b"ok")).boxed())
                }
                _ => unreachable!(),
            }
        }
    })
    .await;
    return_location
        .set(original.join("finish").unwrap())
        .unwrap();
    let fetcher = Fetcher::new(local_config()).unwrap();
    let mut opts = DocumentRequest::new(2);
    opts.cookie = Some(HeaderValue::from_static("session=value; a=b"));
    let result = fetcher.fetch_document(&original, opts).await;
    assert!(matches!(result, Ok(Document::Body(body)) if body == "ok"));
}

#[tokio::test(start_paused = true)]
async fn deadline_includes_redirect_and_streaming_body() {
    let started = Arc::new(Notify::new());
    let body_started = Arc::new(Notify::new());
    let url = serve({
        let started = Arc::clone(&started);
        let body_started = Arc::clone(&body_started);
        move |request| {
            let started = Arc::clone(&started);
            let body_started = Arc::clone(&body_started);
            async move {
                if request.uri().path() == "/" {
                    started.notify_one();
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    redirect("/body")
                } else {
                    let trailers = async move {
                        body_started.notify_one();
                        pending().await
                    };
                    Response::builder()
                        .header(header::TRANSFER_ENCODING, "chunked")
                        .body(
                            Full::new(Bytes::from_static(b"a"))
                                .with_trailers(trailers)
                                .boxed(),
                        )
                        .unwrap()
                }
            }
        }
    })
    .await;
    let fetcher = Fetcher::new(FetchConfig {
        request_timeout: Duration::from_secs(5),
        ..local_config()
    })
    .unwrap();
    // Keep virtual time from auto-advancing while the real sockets become readable.
    let keep_clock = tokio::spawn(async {
        let watchdog = Instant::now() + Duration::from_secs(10);
        while Instant::now() < watchdog {
            tokio::task::yield_now().await;
        }
    });
    let mut request = pin!(fetcher.fetch_document(&url, DocumentRequest::new(4)));
    tokio::select! {
        () = started.notified() => {}
        result = &mut request => panic!("request finished early: {result:?}"),
    }
    tokio::time::advance(Duration::from_secs(4)).await;
    tokio::select! {
        () = body_started.notified() => {}
        result = &mut request => panic!("request finished before the body: {result:?}"),
    }
    tokio::time::advance(Duration::from_secs(2)).await;
    assert!(matches!(request.await, Err(FetchError::Timeout)));
    keep_clock.abort();
}

#[tokio::test(start_paused = true)]
async fn deadline_includes_waiting_for_the_in_flight_budget() {
    let config = FetchConfig {
        max_in_flight_bytes: 4,
        request_timeout: Duration::from_secs(2),
        ..local_config()
    };
    let fetcher = Fetcher::new(config).unwrap();
    let permit = fetcher.reserve_bytes(4).await.unwrap();
    let url = Url::parse("http://127.0.0.1/").unwrap();
    let start = tokio::time::Instant::now();
    let result = tokio::time::timeout(
        config.request_timeout * 2,
        fetcher.fetch_document(&url, DocumentRequest::new(4)),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(FetchError::Timeout)));
    assert!(start.elapsed() >= config.request_timeout);
    drop(permit);
    assert!(fetcher.bytes.try_acquire_many(4).is_ok());
}

#[tokio::test]
async fn requests_identity_and_leaves_gzip_bytes_untouched() {
    // gzip("ok")
    const GZIP: &[u8] = &[
        0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x03, 0xcb, 0xcf, 0x06, 0x00, 0x47,
        0xdd, 0xdc, 0x79, 0x02, 0x00, 0x00, 0x00,
    ];
    let url = serve(|request| async move {
        assert_eq!(request.headers()[header::ACCEPT_ENCODING], "identity");
        assert!(!request.headers().contains_key(header::RANGE));
        Response::builder()
            .header(header::CONTENT_ENCODING, "gzip")
            .header(header::CONTENT_TYPE, "text/plain")
            .body(Full::new(Bytes::from_static(GZIP)).boxed())
            .unwrap()
    })
    .await;
    let fetcher = Fetcher::new(local_config()).unwrap();
    let result = fetcher
        .fetch_document(&url, DocumentRequest::new(GZIP.len() as u64))
        .await;
    assert!(matches!(result, Ok(Document::Body(body)) if body == GZIP));
}
