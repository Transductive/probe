//! Resolve Iceberg metadata relations before DataFusion resolves SQL table names.

use std::{collections::BTreeMap, ops::ControlFlow};

use anyhow::{Result, anyhow, bail};
use datafusion::sql::sqlparser::ast::{
    Ident, ObjectName, ObjectNamePart, Statement, TableAlias, TableFactor, TableVersion, VisitMut,
    VisitorMut,
};

/// Iceberg metadata relations supported by Probe.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Snapshots,
    History,
    Refs,
    Manifests,
    Files,
    DataFiles,
    DeleteFiles,
    Partitions,
}

impl Kind {
    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "snapshots" => Self::Snapshots,
            "history" => Self::History,
            "refs" => Self::Refs,
            "manifests" => Self::Manifests,
            "files" => Self::Files,
            "data_files" => Self::DataFiles,
            "delete_files" => Self::DeleteFiles,
            "partitions" => Self::Partitions,
            _ => return None,
        })
    }

    pub(super) fn snapshot_scoped(self) -> bool {
        !matches!(self, Self::Snapshots | Self::History | Self::Refs)
    }
}

/// A pinned metadata relation resolved within a request's catalog and namespace.
#[derive(Debug, Clone)]
pub(crate) struct Relation {
    pub(super) table: String,
    pub(super) kind: Kind,
    pub(super) snapshot: Option<i64>,
    version_clause: bool,
}

impl Relation {
    pub(crate) fn table(&self) -> &str {
        &self.table
    }
    pub(crate) fn used_version_clause(&self) -> bool {
        self.version_clause
    }
}

/// Translate metadata relations to request-local provider names, retaining SQL aliases.
/// Ordinary SQL table references never use these generated names implicitly.
pub(crate) fn resolve(
    statement: &mut Statement,
    catalog: &str,
    database: &str,
    normalize: bool,
) -> Result<BTreeMap<String, Relation>> {
    if catalog == "local" {
        return Ok(BTreeMap::new());
    }
    let mut visitor = Resolver {
        catalog,
        database,
        normalize,
        relations: BTreeMap::new(),
    };
    match statement.visit(&mut visitor) {
        ControlFlow::Continue(()) => Ok(visitor.relations),
        ControlFlow::Break(error) => Err(error),
    }
}

struct Resolver<'a> {
    catalog: &'a str,
    database: &'a str,
    normalize: bool,
    relations: BTreeMap<String, Relation>,
}

impl Resolver<'_> {
    fn relation(&self, parts: &[String]) -> Result<Option<Relation>> {
        let Some(last) = parts.last() else {
            return Ok(None);
        };
        let mut snapshot = None;
        let (table, kind, qualifiers) = if let Some((table, suffix)) = last.rsplit_once('$') {
            let suffix = if let Some((kind, id)) = suffix.split_once('@') {
                if Kind::parse(kind).is_none() {
                    return Ok(None);
                }
                snapshot = Some(id.parse::<i64>()?);
                kind
            } else {
                suffix
            };
            let Some(kind) = Kind::parse(suffix) else {
                return Ok(None);
            };
            (table, kind, &parts[..parts.len() - 1])
        } else {
            let Some(kind) = Kind::parse(last) else {
                return Ok(None);
            };
            // Keep an ordinary database.files (or catalog.database.files) addressable.
            if parts.len() < 2
                || (parts.len() == 2 && parts[0] == self.database)
                || (parts.len() == 3 && parts[0] == self.catalog && parts[1] == self.database)
            {
                return Ok(None);
            }
            (
                parts[parts.len() - 2].as_str(),
                kind,
                &parts[..parts.len() - 2],
            )
        };
        match qualifiers {
            [] => {}
            [database] if database == self.database => {}
            [catalog, database] if catalog == self.catalog && database == self.database => {}
            _ => bail!("metadata table must be in the request catalog and database"),
        }
        if table.is_empty() {
            bail!("metadata table requires a base table name");
        }
        Ok(Some(Relation {
            table: table.into(),
            kind,
            snapshot,
            version_clause: false,
        }))
    }

    fn rewrite(&mut self, factor: &mut TableFactor) -> Result<()> {
        let TableFactor::Table {
            name,
            alias,
            version,
            args,
            ..
        } = factor
        else {
            return Ok(());
        };
        if args.is_some() {
            return Ok(());
        }
        let Some(parts) = name
            .0
            .iter()
            .map(|part| match part {
                ObjectNamePart::Identifier(id) => {
                    Some(if self.normalize && id.quote_style.is_none() {
                        id.value.to_ascii_lowercase()
                    } else {
                        id.value.clone()
                    })
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(());
        };
        let Some(mut relation) = self.relation(&parts)? else {
            if version.is_some() {
                bail!("VERSION AS OF is supported on Iceberg metadata tables only");
            }
            return Ok(());
        };
        if let Some(version) = version.take() {
            if relation.snapshot.is_some() {
                bail!("snapshot specified twice");
            }
            let TableVersion::VersionAsOf(expr) = version else {
                bail!("metadata time travel requires VERSION AS OF a snapshot ID")
            };
            relation.snapshot = Some(
                expr.to_string()
                    .parse::<i64>()
                    .map_err(|_| anyhow!("snapshot ID must be an integer"))?,
            );
            relation.version_clause = true;
        }
        if relation.snapshot.is_some() && !relation.kind.snapshot_scoped() {
            bail!(
                "this metadata table describes the table's current metadata, and does not support snapshot selection"
            );
        }
        let last = name.0.last().unwrap().clone();
        if alias.is_none()
            && let ObjectNamePart::Identifier(name) = last
        {
            *alias = Some(TableAlias {
                explicit: true,
                name,
                columns: vec![],
                at: None,
            });
        }
        let generated = format!("__probe_metadata_{}", uuid::Uuid::new_v4().simple());
        *name = ObjectName(vec![ObjectNamePart::Identifier(Ident::with_quote(
            '"', &generated,
        ))]);
        self.relations.insert(generated, relation);
        Ok(())
    }
}

impl VisitorMut for Resolver<'_> {
    type Break = anyhow::Error;

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        match self.rewrite(factor) {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => ControlFlow::Break(error),
        }
    }
}
