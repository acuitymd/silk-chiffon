//! The check that a command uses no column of an unsupported type.

use std::sync::Arc;

use datafusion::{
    common::{Result, config::ConfigOptions, tree_node::TreeNodeRecursion},
    datasource::source_as_provider,
    logical_expr::{LogicalPlan, Show, ShowKind},
    optimizer::{
        AnalyzerRule, Optimizer, OptimizerContext,
        decorrelate_lateral_join::DecorrelateLateralJoin,
        decorrelate_predicate_subquery::DecorrelatePredicateSubquery,
        optimize_projections::OptimizeProjections, scalar_subquery_to_join::ScalarSubqueryToJoin,
    },
    prelude::SessionContext,
};

use crate::{provider::PostgresTable, types::UnsupportedType};

/// Rejects a plan that uses a column of an unsupported type.
///
/// `PostgresTable::scan` rejects every read of the column. This also covers plans that use it without a
/// read. DataFusion does not scan a table if it needs no rows, as with `LIMIT 0`, and the output would have
/// the `Null` column that stands for the unsupported one.
#[derive(Debug)]
struct RejectUnsupportedTypes {
    /// The error for `DESCRIBE`, which returns the types of all columns.
    first: UnsupportedType,
}

/// Makes `session` reject every plan that uses a column of `table` with an unsupported type.
pub(crate) fn reject_unsupported_types(session: &SessionContext, table: &PostgresTable) {
    if let Err(first) = table.source.check_types(None) {
        session.add_analyzer_rule(Arc::new(RejectUnsupportedTypes { first }));
    }
}

impl AnalyzerRule for RejectUnsupportedTypes {
    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        // This runs before the optimizer, whose other rules can remove a table that the query names. The
        // last of these removes the columns that nothing uses. It keeps all columns of a subquery that
        // refers to the outer query, so the others turn subqueries into joins first.
        let optimizer = Optimizer::with_rules(vec![
            Arc::new(DecorrelatePredicateSubquery::new()),
            Arc::new(ScalarSubqueryToJoin::new()),
            Arc::new(DecorrelateLateralJoin::new()),
            Arc::new(OptimizeProjections::new()),
        ]);
        let used = optimizer.optimize(plan.clone(), &OptimizerContext::new(), |_, _| {})?;
        used.apply_with_subqueries(|node| {
            match node {
                LogicalPlan::TableScan(scan) => {
                    let provider = source_as_provider(&scan.source)?;
                    if let Some(table) = provider.downcast_ref::<PostgresTable>() {
                        table.source.check_types(scan.projection.as_deref())?;
                    }
                }
                LogicalPlan::Show(Show {
                    kind: ShowKind::Columns { .. } | ShowKind::Describe { .. },
                    ..
                }) => return Err(self.first.clone().into()),
                _ => {}
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(plan)
    }

    fn name(&self) -> &str {
        "reject_unsupported_postgres_types"
    }
}
