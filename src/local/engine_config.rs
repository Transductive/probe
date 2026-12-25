use std::{collections::BTreeMap, fs, io::ErrorKind, path::PathBuf};

use anyhow::{Context, Result, bail};
use datafusion::prelude::SessionConfig;
use serde::Deserialize;
use serde_json::Value;

/// Pass-through native DataFusion session options for the engine pool.
///
/// The JSON file accepts a `defaults` object and an `engines` object keyed by
/// zero-based engine index. Overrides are applied after defaults and validated
/// by DataFusion when the pool is initialized.
///
/// # Example Configuration
///
/// ```json
/// {
///   "defaults": { "datafusion.execution.batch_size": 8192 },
///   "engines": { "1": { "datafusion.execution.target_partitions": 2 } }
/// }
/// ```
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DataFusionConfig {
    defaults: BTreeMap<String, Value>,
    engines: BTreeMap<usize, BTreeMap<String, Value>>,
}

impl DataFusionConfig {
    /// Load session options from an explicit file or the optional default
    /// `config/engines.json` file. An absent default uses native settings.
    pub fn load(path: Option<PathBuf>) -> Result<Self> {
        let optional = path.is_none();
        let path = path.unwrap_or_else(|| "config/engines.json".into());
        let contents = match fs::read(&path) {
            Err(error) if optional && error.kind() == ErrorKind::NotFound => {
                return Ok(Self::default());
            }
            result => result.with_context(|| format!("read engine config {}", path.display()))?,
        };
        serde_json::from_slice(&contents)
            .with_context(|| format!("parse engine config {}", path.display()))
    }

    pub(super) fn sessions(&self, count: usize, cpu_threads: usize) -> Result<Vec<SessionConfig>> {
        if let Some(index) = self.engines.keys().find(|&&index| index >= count) {
            bail!("engine config index {index} is outside the configured pool of {count}");
        }
        let mut defaults = SessionConfig::new().with_target_partitions(cpu_threads);
        apply_options(&mut defaults, &self.defaults).context("DataFusion engine defaults")?;

        (0..count)
            .map(|index| {
                let mut config = defaults.clone();
                if let Some(overrides) = self.engines.get(&index) {
                    apply_options(&mut config, overrides)
                        .with_context(|| format!("DataFusion engine {index}"))?;
                }
                Ok(config)
            })
            .collect()
    }
}

fn apply_options(config: &mut SessionConfig, options: &BTreeMap<String, Value>) -> Result<()> {
    for (key, value) in options {
        let text;
        let value = match value {
            Value::String(value) => value.as_str(),
            Value::Bool(_) | Value::Number(_) => {
                text = value.to_string();
                &text
            }
            _ => bail!("DataFusion option {key} requires a string, boolean, or number"),
        };
        config
            .options_mut()
            .set(key, value)
            .with_context(|| format!("invalid DataFusion option {key}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_defaults_and_per_engine_overrides_are_validated_by_datafusion() {
        let config: DataFusionConfig = serde_json::from_str(r#"{
            "defaults": { "datafusion.execution.batch_size": 512, "datafusion.optimizer.repartition_joins": false },
            "engines": { "1": { "datafusion.execution.batch_size": "128", "datafusion.execution.target_partitions": 3 } }
        }"#).unwrap();
        let sessions = config.sessions(2, 2).unwrap();
        assert_eq!(sessions[0].batch_size(), 512);
        assert_eq!(sessions[0].target_partitions(), 2);
        assert_eq!(sessions[1].batch_size(), 128);
        assert_eq!(sessions[1].target_partitions(), 3);
        assert!(!sessions[1].options().optimizer.repartition_joins);
        assert!(config.sessions(1, 2).is_err());

        for key in [
            "datafusion.execution.batch_size",
            "datafusion.execution.no_such_option",
        ] {
            let mut invalid = DataFusionConfig::default();
            invalid
                .defaults
                .insert(key.to_owned(), Value::String("bad".to_owned()));
            let error = invalid.sessions(1, 2).unwrap_err();
            assert!(format!("{error:#}").contains(key));
        }
    }
}
