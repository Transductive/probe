//! Query and physical scan spans retain their context across engine runtimes.

use std::collections::HashMap;

use opentelemetry::{
    Context, KeyValue, global,
    propagation::TextMapPropagator,
    trace::{Status, TraceContextExt, Tracer},
};
use opentelemetry_sdk::propagation::TraceContextPropagator;

use crate::contract::QueryClient;

pub(super) fn parent_context(client: &QueryClient) -> Context {
    let headers: HashMap<String, String> = [
        ("traceparent", &client.traceparent),
        ("tracestate", &client.tracestate),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.as_ref().map(|value| (key.to_owned(), value.clone())))
    .collect();
    TraceContextPropagator::new().extract(&headers)
}

#[derive(Debug)]
pub(super) struct SpanScope {
    context: Context,
    finished: bool,
}

impl SpanScope {
    pub fn new(
        parent: &Context,
        name: &'static str,
        attributes: impl IntoIterator<Item = KeyValue>,
    ) -> Self {
        let tracer = global::tracer("probe");
        let span = tracer
            .span_builder(name)
            .with_attributes(attributes.into_iter().collect::<Vec<_>>())
            .start_with_context(&tracer, parent);
        let scope = Self {
            context: parent.with_span(span),
            finished: false,
        };
        scope.attribute(KeyValue::new("probe.outcome", "interrupted"));
        scope
    }

    pub fn context(&self) -> Context {
        self.context.clone()
    }

    pub fn attribute(&self, attribute: KeyValue) {
        self.context.span().set_attribute(attribute);
    }

    pub fn outcome(&self, outcome: &'static str, failed: bool) {
        self.attribute(KeyValue::new("probe.outcome", outcome));
        if failed {
            self.error_status(outcome);
        }
    }

    pub fn error_status(&self, outcome: &'static str) {
        self.context.span().set_status(Status::error(outcome));
    }

    pub fn finish(&mut self, outcome: &'static str, failed: bool) {
        self.outcome(outcome, failed);
        self.context.span().end();
        self.finished = true;
    }
}

impl Drop for SpanScope {
    fn drop(&mut self) {
        if !self.finished {
            self.context.span().end();
        }
    }
}

pub(super) fn trace_identity(context: &Context) -> (Option<String>, bool) {
    let span = context.span();
    let identity = span.span_context();
    let valid = identity.is_valid() && !identity.is_remote();
    (
        valid.then(|| identity.trace_id().to_string()),
        valid && identity.is_sampled(),
    )
}
