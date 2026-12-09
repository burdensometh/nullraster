mod audit;
mod audit_output;
mod exchange;
mod input;
mod line;
mod pipe;
mod sparse;
mod text;

pub use audit_output::AuditOutput;
pub use audit::{ColumnAudit, DeliveryAudit, Summary};
pub use exchange::{ExchangeReader, ExchangeWriter, Manifest, ProjectedColumn};
pub use input::{read_table, InputGroup, InputTable, TableReader};
pub use pipe::{export_seek, export_stream, pack_exchange, pack_table, Transfer};
pub use sparse::{pack_sparse, SparseTableReader};
pub use text::{format_cell, parse_cell};
mod evidence;
pub use evidence::{write_evidence, write_inventory, write_summary};

/// Per-request batch deliveries build on the exchange writer/audit here; the
/// shared scan engine lives in [`crate::batch`] and is re-exported for
/// convenience.
pub use crate::batch;
