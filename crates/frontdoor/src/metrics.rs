//! The front door's Prometheus metrics and health check.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use http::header::CONTENT_TYPE;
use http::{Method, Request, Response, StatusCode};
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;

const HEADER_DEADLINE: Duration = Duration::from_secs(10);

/// Counts of the statements a front door routed since it started: those answered from the
/// mirror, and those sent to Snowflake by the key [superheavy_telemetry::fallback] gives their
/// reason, so the label values are a fixed set that carries no names, SQL or data.
#[derive(Debug, Default)]
pub struct Metrics {
    served: AtomicU64,
    live: Mutex<BTreeMap<&'static str, u64>>,
}

impl Metrics {
    pub fn served(&self) {
        self.served.fetch_add(1, Ordering::Relaxed);
    }

    pub fn live(&self, reason: &str) {
        *self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(superheavy_telemetry::fallback(reason))
            .or_default() += 1;
    }

    /// The counts in the Prometheus text exposition format 0.0.4, with whether the bypass is on
    /// when the front door has a mirror.
    pub fn render(&self, bypass: Option<bool>) -> String {
        let live = self
            .live
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP superheavy_build_info The running Superheavy version.\n\
             # TYPE superheavy_build_info gauge\n\
             superheavy_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );
        let _ = writeln!(
            out,
            "# HELP superheavy_frontdoor_statements_total Statements the front door routed, by where they were answered.\n\
             # TYPE superheavy_frontdoor_statements_total counter\n\
             superheavy_frontdoor_statements_total{{answered=\"mirror\"}} {}\n\
             superheavy_frontdoor_statements_total{{answered=\"snowflake\"}} {}",
            self.served.load(Ordering::Relaxed),
            live.values().sum::<u64>()
        );
        let _ = writeln!(
            out,
            "# HELP superheavy_frontdoor_snowflake_statements_total Routed statements sent to Snowflake, by reason.\n\
             # TYPE superheavy_frontdoor_snowflake_statements_total counter"
        );
        for (reason, count) in &live {
            let _ = writeln!(
                out,
                "superheavy_frontdoor_snowflake_statements_total{{reason=\"{}\"}} {count}",
                escape(reason)
            );
        }
        if let Some(on) = bypass {
            let _ = writeln!(
                out,
                "# HELP superheavy_frontdoor_bypass 1 while every query is sent live to Snowflake.\n\
                 # TYPE superheavy_frontdoor_bypass gauge\n\
                 superheavy_frontdoor_bypass {}",
                u8::from(on)
            );
        }
        out
    }
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Answers GET /metrics and GET /healthz on LISTENER until the process ends.
pub(crate) async fn serve(listener: TcpListener, metrics: Arc<Metrics>, bypass: Option<PathBuf>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            continue;
        };
        let metrics = metrics.clone();
        let bypass = bypass.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |request: Request<Incoming>| {
                let metrics = metrics.clone();
                let bypass = bypass.clone();
                async move { Ok::<_, Infallible>(answer(&request, &metrics, bypass).await) }
            });
            let _ = hyper::server::conn::http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(HEADER_DEADLINE)
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

async fn answer(
    request: &Request<Incoming>,
    metrics: &Metrics,
    bypass: Option<PathBuf>,
) -> Response<Full<Bytes>> {
    let reply = |status: StatusCode, content_type: &'static str, body: String| {
        Response::builder()
            .status(status)
            .header(CONTENT_TYPE, content_type)
            .body(Full::new(Bytes::from(body)))
            .expect("a status and a static header make a response")
    };
    if request.method() != Method::GET {
        return reply(
            StatusCode::METHOD_NOT_ALLOWED,
            "text/plain; charset=utf-8",
            "only GET\n".into(),
        );
    }
    match request.uri().path() {
        "/metrics" => {
            let bypass = match bypass {
                Some(file) => Some(crate::switched_on(Some(&file)).await),
                None => None,
            };
            reply(
                StatusCode::OK,
                "text/plain; version=0.0.4; charset=utf-8",
                metrics.render(bypass),
            )
        }
        "/healthz" => reply(StatusCode::OK, "text/plain; charset=utf-8", "ok\n".into()),
        _ => reply(
            StatusCode::NOT_FOUND,
            "text/plain; charset=utf-8",
            "not found\n".into(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_render_as_prometheus_text_with_reasons_as_whitelisted_keys() {
        let metrics = Metrics::default();
        metrics.served();
        metrics.served();
        metrics.live("unsupported:parse");
        metrics.live("unsupported:fn:ZQ_SECRET_UDF(x)");
        metrics.live("unsupported:parse");
        let text = metrics.render(Some(false));
        let version = env!("CARGO_PKG_VERSION");
        assert_eq!(
            text,
            format!(
                "# HELP superheavy_build_info The running Superheavy version.
# TYPE superheavy_build_info gauge
superheavy_build_info{{version=\"{version}\"}} 1
# HELP superheavy_frontdoor_statements_total Statements the front door routed, by where they were answered.
# TYPE superheavy_frontdoor_statements_total counter
superheavy_frontdoor_statements_total{{answered=\"mirror\"}} 2
superheavy_frontdoor_statements_total{{answered=\"snowflake\"}} 3
# HELP superheavy_frontdoor_snowflake_statements_total Routed statements sent to Snowflake, by reason.
# TYPE superheavy_frontdoor_snowflake_statements_total counter
superheavy_frontdoor_snowflake_statements_total{{reason=\"parse_error\"}} 2
superheavy_frontdoor_snowflake_statements_total{{reason=\"udf\"}} 1
# HELP superheavy_frontdoor_bypass 1 while every query is sent live to Snowflake.
# TYPE superheavy_frontdoor_bypass gauge
superheavy_frontdoor_bypass 0
"
            )
        );
        assert!(!metrics.render(None).contains("bypass"));
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(escape("a\\b\"c\nd"), "a\\\\b\\\"c\\nd");
    }
}
