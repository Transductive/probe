//! Bounded, request-local execution profiles retained alongside query activity.

mod iceberg_scan;

use std::{
    fmt::{self, Write},
    sync::{Arc, Mutex, Weak},
};

use datafusion::{
    common::tree_node::{Transformed, TreeNode},
    error::Result,
    physical_plan::{ExecutionPlan, displayable, metrics::MetricValue},
};
use iceberg_datafusion::physical_plan::IcebergTableScan;
use serde::Serialize;

use iceberg_scan::{IcebergScanProfile, ProfiledIcebergScan};

const MAX_PLAN_BYTES: usize = 64 * 1024;
const MAX_OPERATORS: usize = 128;
const MAX_METRICS_PER_OPERATOR: usize = 48;

#[derive(Clone, Serialize)]
pub(super) struct QueryProfile {
    physical_plan: String,
    truncated: bool,
    finalized: bool,
    operators: Vec<OperatorProfile>,
    iceberg_scans: Vec<IcebergScanProfile>,
}

#[derive(Clone, Serialize)]
struct OperatorProfile {
    id: usize,
    parent_id: Option<usize>,
    name: String,
    metrics: Vec<OperatorMetric>,
}

#[derive(Clone, Serialize)]
struct OperatorMetric {
    name: String,
    value: usize,
    display: String,
    unit: Option<&'static str>,
}

#[derive(Default)]
pub(super) struct ProfileStore {
    state: Mutex<ProfileState>,
}

#[derive(Default)]
struct ProfileState {
    live: Option<Weak<dyn ExecutionPlan>>,
    finalized: Option<QueryProfile>,
}

impl ProfileStore {
    pub fn start(self: &Arc<Self>, plan: Arc<dyn ExecutionPlan>) -> ProfileGuard {
        self.state.lock().unwrap().live = Some(Arc::downgrade(&plan));
        ProfileGuard {
            store: self.clone(),
            plan,
        }
    }

    pub fn snapshot(&self) -> Option<QueryProfile> {
        let live = {
            let state = self.state.lock().unwrap();
            if let Some(profile) = &state.finalized {
                return Some(profile.clone());
            }
            state.live.as_ref().and_then(Weak::upgrade)
        };
        live.map(|plan| QueryProfile::capture(&plan, false))
    }
}

pub(super) struct ProfileGuard {
    store: Arc<ProfileStore>,
    plan: Arc<dyn ExecutionPlan>,
}

impl Drop for ProfileGuard {
    fn drop(&mut self) {
        let profile = QueryProfile::capture(&self.plan, true);
        let mut state = self.store.state.lock().unwrap();
        state.finalized = Some(profile);
        state.live = None;
    }
}

pub(super) fn instrument(
    plan: Arc<dyn ExecutionPlan>,
    catalog: &str,
    context: opentelemetry::Context,
    storage: super::StorageIoConfig,
    batch_size: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    Ok(plan
        .transform_up(|plan| {
            if plan.is::<IcebergTableScan>() {
                Ok(Transformed::yes(Arc::new(ProfiledIcebergScan::new(
                    plan,
                    catalog,
                    context.clone(),
                    storage,
                    batch_size,
                ))
                    as Arc<dyn ExecutionPlan>))
            } else if let Some(scan) = plan.downcast_ref::<super::iceberg_metadata::MetadataScan>()
            {
                Ok(Transformed::yes(
                    Arc::new(scan.with_scope(context.clone())) as Arc<dyn ExecutionPlan>
                ))
            } else {
                Ok(Transformed::no(plan))
            }
        })?
        .data)
}

impl QueryProfile {
    fn capture(plan: &Arc<dyn ExecutionPlan>, finalized: bool) -> Self {
        let mut text = BoundedPlanText(String::new());
        let mut truncated = write!(text, "{}", displayable(plan.as_ref()).indent(true)).is_err();
        let mut operators = Vec::new();
        let mut iceberg_scans = Vec::new();
        let mut pending = vec![(plan.clone(), None)];
        while let Some((operator, parent_id)) = pending.pop() {
            if operators.len() >= MAX_OPERATORS {
                truncated = true;
                break;
            }
            let id = operators.len();
            let mut metrics = Vec::new();
            if let Some(set) = operator.metrics() {
                for metric in set.aggregate_by_name().sorted_for_display().iter() {
                    let value = metric.value();
                    if matches!(
                        value,
                        MetricValue::StartTimestamp(_) | MetricValue::EndTimestamp(_)
                    ) {
                        continue;
                    }
                    if metrics.len() == MAX_METRICS_PER_OPERATOR {
                        truncated = true;
                        break;
                    }
                    metrics.push(OperatorMetric {
                        name: value.name().to_owned(),
                        value: value.as_usize(),
                        display: value.to_string(),
                        unit: matches!(
                            value,
                            MetricValue::ElapsedCompute(_) | MetricValue::Time { .. }
                        )
                        .then_some("ns"),
                    });
                }
            }
            if let Some(scan) = operator.downcast_ref::<ProfiledIcebergScan>() {
                iceberg_scans.push(scan.profile(id));
            }
            operators.push(OperatorProfile {
                id,
                parent_id,
                name: operator.name().to_owned(),
                metrics,
            });
            for child in operator.children().into_iter().rev() {
                pending.push((child.clone(), Some(id)));
            }
        }
        Self {
            physical_plan: text.0,
            truncated,
            finalized,
            operators,
            iceberg_scans,
        }
    }
}

struct BoundedPlanText(String);

impl Write for BoundedPlanText {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let remaining = MAX_PLAN_BYTES.saturating_sub(self.0.len());
        if value.len() > remaining {
            self.0
                .push_str(&value[..value.floor_char_boundary(remaining)]);
            return Err(fmt::Error);
        }
        self.0.push_str(value);
        Ok(())
    }
}
