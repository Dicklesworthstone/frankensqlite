//! §5.10.3-5.10.5 Physical Merge: Structured Page Patches & Safety Ladder.
//!
//! Implements the parse→merge→repack pipeline for B-tree pages and the
//! commit-time merge policy ladder (§5.10.4).
//!
//! **Key invariant (normative):** Physical merge MUST NOT be implemented as
//! "apply two byte patches to the same base page."  Instead, it operates on
//! parsed semantic objects keyed by stable cell digests, not raw byte offsets.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

use tracing::{debug, info};

use fsqlite_types::{
    BTreePageHeader, BTreePageType, BtreeRef, CommitSeq, IntentOp, MergePageKind, PageNumber,
    PageSize, SchemaEpoch, SemanticKeyKind, SemanticKeyRef, Snapshot,
};

use crate::deterministic_rebase::{
    BaseRowReader, RebaseError, RebaseSchemaLookup, check_rebase_eligibility, deterministic_rebase,
};
use crate::lifecycle::WriteMergePolicy;

// ---------------------------------------------------------------------------
// Error types
// ---------------------------------------------------------------------------

/// Errors produced by the physical merge pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeError {
    /// Raw XOR merge attempted on a `SQLite` structured page.
    RawXorForbiddenForStructuredPage,
    /// Schema epoch mismatch — merge across DDL/VACUUM boundary forbidden.
    SchemaEpochMismatch { expected: u64, actual: u64 },
    /// Page buffer too small or invalid for the claimed page size.
    InvalidPageBuffer,
    /// Page type is not a recognized B-tree type.
    UnrecognizedPageType { raw: u8 },
    /// Cell overlap detected — no safe merge exists.
    CellOverlap { cell_key_digest: [u8; 16] },
    /// Header mutations from both patches — non-commutative conflict.
    HeaderConflict,
    /// Deterministic rebase failed (wraps inner error).
    RebaseFailed(RebaseError),
    /// Cell content area would overflow the page after merge.
    PageOverflow {
        required_bytes: usize,
        available_bytes: usize,
    },
    /// Page parse error from fsqlite-types.
    PageParseError(String),
}

impl std::fmt::Display for MergeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RawXorForbiddenForStructuredPage => {
                f.write_str("raw XOR merge forbidden for `SQLite` structured pages")
            }
            Self::SchemaEpochMismatch { expected, actual } => {
                write!(
                    f,
                    "schema epoch mismatch: expected {expected}, got {actual}"
                )
            }
            Self::InvalidPageBuffer => f.write_str("invalid page buffer"),
            Self::UnrecognizedPageType { raw } => {
                write!(f, "unrecognized page type byte: 0x{raw:02x}")
            }
            Self::CellOverlap { cell_key_digest } => {
                write!(
                    f,
                    "cell overlap on digest {:02x}{:02x}{:02x}{:02x}...",
                    cell_key_digest[0], cell_key_digest[1], cell_key_digest[2], cell_key_digest[3]
                )
            }
            Self::HeaderConflict => {
                f.write_str("non-commutative header mutations from both patches")
            }
            Self::RebaseFailed(inner) => write!(f, "deterministic rebase failed: {inner}"),
            Self::PageOverflow {
                required_bytes,
                available_bytes,
            } => {
                write!(
                    f,
                    "page overflow: need {required_bytes} bytes, only {available_bytes} available"
                )
            }
            Self::PageParseError(msg) => write!(f, "page parse error: {msg}"),
        }
    }
}

impl std::error::Error for MergeError {}

impl From<RebaseError> for MergeError {
    fn from(e: RebaseError) -> Self {
        Self::RebaseFailed(e)
    }
}

// ---------------------------------------------------------------------------
// StructuredPagePatch types (§5.10.3 normative)
// ---------------------------------------------------------------------------

/// A single header mutation for a B-tree page.
///
/// Header ops are non-commutative: if both patches include header mutations
/// that cannot be serialized without ambiguity, the merge MUST reject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeaderOp {
    /// Set cell count to a new value.
    SetCellCount(u16),
    /// Set the right-most child pointer (interior pages only).
    SetRightMostChild(PageNumber),
}

/// Operation kind for a single cell within a B-tree page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CellOpKind {
    /// Insert a new cell with the given raw bytes.
    Insert { cell_bytes: Vec<u8> },
    /// Delete the cell.
    Delete,
    /// Replace the cell with new raw bytes.
    Replace { new_cell_bytes: Vec<u8> },
}

/// Free-space layout operation (derived during repack).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreeSpaceOp {
    /// Add a free block.
    AddFreeblock { offset: u16, size: u16 },
}

/// A semantic cell operation keyed by a stable digest, not a physical offset.
///
/// `cell_key_digest` MUST be derived from the same domain-separated semantic
/// key digest as [`SemanticKeyRef::key_digest`] (§5.10.7 normative).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CellOp {
    /// Stable BLAKE3-based digest of the semantic key (rowid or index key).
    pub cell_key_digest: [u8; 16],
    /// The operation to apply to this cell.
    pub kind: CellOpKind,
}

/// Byte-range XOR patch for opaque pages only (§5.10.3 normative).
///
/// FORBIDDEN for `SQLite` structured pages under all SAFE builds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeXorPatch {
    /// Byte offset within the page.
    pub offset: u32,
    /// XOR delta bytes.
    pub data: Vec<u8>,
}

/// Structured page patch (§5.10.3 normative representation).
///
/// Merge operations are keyed by stable identifiers (cell digests), not
/// physical byte offsets.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StructuredPagePatch {
    /// Header mutations (derived during repack; SHOULD be empty for SAFE B-tree leaf).
    pub header_ops: Vec<HeaderOp>,
    /// Cell-level operations, mergeable when disjoint by `cell_key_digest`.
    pub cell_ops: Vec<CellOp>,
    /// Free-space layout ops (derived during repack; SHOULD be empty for SAFE B-tree leaf).
    pub free_ops: Vec<FreeSpaceOp>,
    /// Raw XOR ranges — FORBIDDEN for `SQLite` structured pages.
    pub raw_xor_ranges: Vec<RangeXorPatch>,
}

impl StructuredPagePatch {
    /// Whether this patch is empty (no operations).
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.header_ops.is_empty()
            && self.cell_ops.is_empty()
            && self.free_ops.is_empty()
            && self.raw_xor_ranges.is_empty()
    }

    /// Validate that raw XOR ranges are empty for structured pages.
    ///
    /// # Errors
    ///
    /// Returns `MergeError::RawXorForbiddenForStructuredPage` if this patch
    /// contains raw XOR ranges and the page kind is `SQLite`-structured.
    pub fn validate_no_raw_xor_for_structured(
        &self,
        page_kind: MergePageKind,
    ) -> Result<(), MergeError> {
        if page_kind.is_sqlite_structured() && !self.raw_xor_ranges.is_empty() {
            return Err(MergeError::RawXorForbiddenForStructuredPage);
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Parsed page representation
// ---------------------------------------------------------------------------

/// A cell extracted from a B-tree page, with its semantic key digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCell<'a> {
    /// The semantic key digest (same domain as `SemanticKeyRef.key_digest`).
    pub cell_key_digest: [u8; 16],
    /// The raw cell bytes (on-page representation, excluding cell pointer).
    pub cell_bytes: &'a [u8],
    /// For table B-trees: the rowid.  For index B-trees: `None`.
    pub rowid: Option<i64>,
}

/// A B-tree page parsed into its semantic components.
#[derive(Debug, Clone)]
pub struct ParsedPage<'a> {
    /// The page type.
    pub page_type: BTreePageType,
    /// Header offset (0 normally, 100 for page 1).
    pub header_offset: usize,
    /// The parsed header.
    pub header: BTreePageHeader,
    /// Cells in cell-pointer order, keyed by digest.
    pub cells: Vec<ParsedCell<'a>>,
    /// Page size.
    pub page_size: PageSize,
    /// Reserved bytes per page.
    pub reserved_per_page: u8,
    /// B-tree reference used for digest computation (caller-supplied context).
    pub btree_ref: BtreeRef,
}

/// Extracted cell data: (`raw_bytes`, `optional_rowid`, `key_digest`).
type CellExtract<'a> = (&'a [u8], Option<i64>, [u8; 16]);

// ---------------------------------------------------------------------------
// Parse phase
// ---------------------------------------------------------------------------

/// Parse a B-tree page into its semantic cell array.
///
/// Each cell gets a `cell_key_digest` derived from the same domain-separated
/// BLAKE3 computation as `SemanticKeyRef::compute_digest`, ensuring alignment
/// with the intent log's key references.
///
/// # Errors
///
/// Returns [`MergeError::PageParseError`] or [`MergeError::InvalidPageBuffer`]
/// if the page buffer is invalid or truncated.
pub fn parse_btree_page(
    page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
    is_page1: bool,
    btree_ref: BtreeRef,
) -> Result<ParsedPage<'_>, MergeError> {
    let header = BTreePageHeader::parse(page, page_size, reserved_per_page, is_page1)
        .map_err(|e| MergeError::PageParseError(format!("{e}")))?;

    let header_size = header.header_size();
    let header_offset = header.header_offset;
    let ptr_array_start = header_offset + header_size;
    let cell_count = usize::from(header.cell_count);

    let mut cells = Vec::with_capacity(cell_count);
    let usable = page_size.usable(reserved_per_page) as usize;

    for i in 0..cell_count {
        let ptr_offset = ptr_array_start + i * 2;
        if ptr_offset + 2 > page.len() {
            return Err(MergeError::InvalidPageBuffer);
        }
        let cell_offset = usize::from(u16::from_be_bytes([page[ptr_offset], page[ptr_offset + 1]]));

        if cell_offset >= usable || cell_offset < ptr_array_start + cell_count * 2 {
            return Err(MergeError::PageParseError(format!(
                "cell pointer {i} out of bounds: {cell_offset}"
            )));
        }

        let (cell_bytes, rowid, cell_key_digest) =
            extract_cell_with_digest(page, cell_offset, usable, header.page_type, btree_ref)?;

        cells.push(ParsedCell {
            cell_key_digest,
            cell_bytes,
            rowid,
        });
    }

    Ok(ParsedPage {
        page_type: header.page_type,
        header_offset,
        header,
        cells,
        page_size,
        reserved_per_page,
        btree_ref,
    })
}

/// Extract a single cell's raw bytes, rowid (if table B-tree), and key digest.
#[allow(clippy::cast_possible_truncation)]
fn extract_cell_with_digest(
    page: &[u8],
    cell_offset: usize,
    usable: usize,
    page_type: BTreePageType,
    btree_ref: BtreeRef,
) -> Result<CellExtract<'_>, MergeError> {
    let remaining = &page[cell_offset..usable.min(page.len())];

    match page_type {
        BTreePageType::LeafTable => parse_leaf_table_cell(remaining, btree_ref, usable as u32),
        BTreePageType::LeafIndex => parse_leaf_index_cell(remaining, btree_ref, usable as u32),
        BTreePageType::InteriorTable => parse_interior_table_cell(remaining, btree_ref),
        BTreePageType::InteriorIndex => {
            parse_interior_index_cell(remaining, btree_ref, usable as u32)
        }
    }
}

/// Parse a leaf table cell: `[varint payload_size][varint rowid][payload...][overflow?]`
fn parse_leaf_table_cell(
    data: &[u8],
    btree_ref: BtreeRef,
    usable: u32,
) -> Result<CellExtract<'_>, MergeError> {
    let (payload_size, n1) =
        fsqlite_types::serial_type::read_varint(data).ok_or(MergeError::InvalidPageBuffer)?;
    let (rowid_u64, n2) = fsqlite_types::serial_type::read_varint(&data[n1..])
        .ok_or(MergeError::InvalidPageBuffer)?;

    #[allow(clippy::cast_possible_wrap)]
    let rowid = rowid_u64 as i64;

    let header_len = n1 + n2;
    let local_payload = compute_local_payload_size(payload_size, usable, true);
    let has_overflow = payload_size > u64::from(local_payload);

    let total_cell_size = header_len + local_payload as usize + if has_overflow { 4 } else { 0 };
    if total_cell_size > data.len() {
        return Err(MergeError::InvalidPageBuffer);
    }

    let cell_bytes = &data[..total_cell_size];

    let digest = table_rowid_digest(btree_ref, rowid);

    Ok((cell_bytes, Some(rowid), digest))
}

/// Parse a leaf index cell: `[varint payload_size][payload...][overflow?]`
fn parse_leaf_index_cell(
    data: &[u8],
    btree_ref: BtreeRef,
    usable: u32,
) -> Result<CellExtract<'_>, MergeError> {
    let (payload_size, n1) =
        fsqlite_types::serial_type::read_varint(data).ok_or(MergeError::InvalidPageBuffer)?;

    let local_payload = compute_local_payload_size(payload_size, usable, false);
    let has_overflow = payload_size > u64::from(local_payload);
    let total_cell_size = n1 + local_payload as usize + if has_overflow { 4 } else { 0 };
    if total_cell_size > data.len() {
        return Err(MergeError::InvalidPageBuffer);
    }

    let cell_bytes = &data[..total_cell_size];

    // For index pages, use the payload + overflow pointer as canonical key bytes
    // to ensure uniqueness even when common prefixes overflow (§5.10.3).
    let payload_start = n1;
    let payload_end = n1 + local_payload as usize + if has_overflow { 4 } else { 0 };
    let key_bytes = &data[payload_start..payload_end];

    let digest = SemanticKeyRef::compute_digest(SemanticKeyKind::IndexEntry, btree_ref, key_bytes);

    Ok((cell_bytes, None, digest))
}

/// Parse an interior table cell: `[4-byte left_child][varint rowid]`
fn parse_interior_table_cell(
    data: &[u8],
    btree_ref: BtreeRef,
) -> Result<CellExtract<'_>, MergeError> {
    if data.len() < 4 {
        return Err(MergeError::InvalidPageBuffer);
    }
    let (rowid_u64, n) =
        fsqlite_types::serial_type::read_varint(&data[4..]).ok_or(MergeError::InvalidPageBuffer)?;

    #[allow(clippy::cast_possible_wrap)]
    let rowid = rowid_u64 as i64;

    let cell_end = 4 + n;
    if cell_end > data.len() {
        return Err(MergeError::InvalidPageBuffer);
    }
    let cell_bytes = &data[..cell_end];

    let digest = table_rowid_digest(btree_ref, rowid);

    Ok((cell_bytes, Some(rowid), digest))
}

fn table_rowid_digest(btree_ref: BtreeRef, rowid: i64) -> [u8; 16] {
    let mut key_bytes = [0u8; 10];
    let key_len = encode_table_rowid_key(rowid, &mut key_bytes);
    SemanticKeyRef::compute_digest(SemanticKeyKind::TableRow, btree_ref, &key_bytes[..key_len])
}

fn encode_table_rowid_key(rowid: i64, buf: &mut [u8; 10]) -> usize {
    fsqlite_types::serial_type::write_varint(buf, rowid as u64)
}

/// Parse an interior index cell: `[4-byte left_child][varint payload_size][payload...][overflow?]`
fn parse_interior_index_cell(
    data: &[u8],
    btree_ref: BtreeRef,
    usable: u32,
) -> Result<CellExtract<'_>, MergeError> {
    if data.len() < 4 {
        return Err(MergeError::InvalidPageBuffer);
    }
    let (payload_size, n1) =
        fsqlite_types::serial_type::read_varint(&data[4..]).ok_or(MergeError::InvalidPageBuffer)?;

    let local_payload = compute_local_payload_size(payload_size, usable, false);
    let has_overflow = payload_size > u64::from(local_payload);
    let total = 4 + n1 + local_payload as usize + if has_overflow { 4 } else { 0 };
    if total > data.len() {
        return Err(MergeError::InvalidPageBuffer);
    }
    let cell_end = total;

    let cell_bytes = &data[..cell_end];

    // Use [left_child][payload][overflow] as canonical key bytes for interior index pages.
    let key_bytes = &data[..cell_end];

    let digest = SemanticKeyRef::compute_digest(SemanticKeyKind::IndexEntry, btree_ref, key_bytes);

    Ok((cell_bytes, None, digest))
}

/// Compute local payload size (simplified version for merge pipeline).
///
/// This follows the `SQLite` formula: if total payload fits in `max_local`,
/// all bytes are local; otherwise `min_local` bytes plus remainder go to overflow.
#[must_use]
fn compute_local_payload_size(payload_size: u64, usable: u32, is_table_leaf: bool) -> u32 {
    let payload = u32::try_from(payload_size).unwrap_or(u32::MAX);
    let max_local = if is_table_leaf {
        usable.saturating_sub(35)
    } else {
        ((usable.saturating_sub(12)) * 64 / 255).saturating_sub(23)
    };
    if payload <= max_local {
        return payload;
    }
    let min_local = ((usable.saturating_sub(12)) * 32 / 255).saturating_sub(23);
    let divisor = usable.saturating_sub(4);
    if divisor == 0 {
        return min_local;
    }
    let surplus = (payload.saturating_sub(min_local)) % divisor;
    if surplus <= max_local.saturating_sub(min_local) {
        min_local + surplus
    } else {
        min_local
    }
}

// ---------------------------------------------------------------------------
// Diff phase: generate StructuredPagePatch from two parsed pages
// ---------------------------------------------------------------------------

/// Compute a `StructuredPagePatch` representing the delta from `base` to `modified`.
///
/// Both pages must have the same page type and table context.
///
/// # Errors
///
/// Returns [`MergeError::PageParseError`] if the page types don't match.
pub fn diff_parsed_pages(
    base: &ParsedPage<'_>,
    modified: &ParsedPage<'_>,
) -> Result<StructuredPagePatch, MergeError> {
    if base.page_type != modified.page_type {
        return Err(MergeError::PageParseError(
            "page type mismatch between base and modified".into(),
        ));
    }

    let mut cell_ops = Vec::new();

    // Build index of base cells by digest
    let mut base_cells: HashMap<[u8; 16], &ParsedCell<'_>> =
        HashMap::with_capacity(base.cells.len());
    for c in &base.cells {
        if base_cells.insert(c.cell_key_digest, c).is_some() {
            return Err(MergeError::PageParseError(
                "hash collision in base cells".into(),
            ));
        }
    }

    let mut modified_cells: HashMap<[u8; 16], &ParsedCell<'_>> =
        HashMap::with_capacity(modified.cells.len());
    for c in &modified.cells {
        if modified_cells.insert(c.cell_key_digest, c).is_some() {
            return Err(MergeError::PageParseError(
                "hash collision in modified cells".into(),
            ));
        }
    }

    // Detect inserts and replacements
    for mc in &modified.cells {
        if let Some(bc) = base_cells.get(&mc.cell_key_digest) {
            if bc.cell_bytes != mc.cell_bytes {
                cell_ops.push(CellOp {
                    cell_key_digest: mc.cell_key_digest,
                    kind: CellOpKind::Replace {
                        new_cell_bytes: mc.cell_bytes.to_vec(),
                    },
                });
            }
        } else {
            cell_ops.push(CellOp {
                cell_key_digest: mc.cell_key_digest,
                kind: CellOpKind::Insert {
                    cell_bytes: mc.cell_bytes.to_vec(),
                },
            });
        }
    }

    // Detect deletes
    for bc in &base.cells {
        if !modified_cells.contains_key(&bc.cell_key_digest) {
            cell_ops.push(CellOp {
                cell_key_digest: bc.cell_key_digest,
                kind: CellOpKind::Delete,
            });
        }
    }

    Ok(StructuredPagePatch {
        header_ops: Vec::new(),
        cell_ops,
        free_ops: Vec::new(),
        raw_xor_ranges: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// Merge phase (§5.10.3 normative)
// ---------------------------------------------------------------------------

/// Merge two `StructuredPagePatch`es that are disjoint by `cell_key_digest`.
///
/// # Safety constraints (normative)
///
/// - `header_ops`: non-commutative; if both patches have header mutations → reject.
/// - `free_ops`: safely mergeable; defragmentation intent is naturally preserved during the canonical repack.
/// - `raw_xor_ranges`: MUST be empty for structured pages.
/// - `cell_ops`: mergeable when disjoint by `cell_key_digest`.
///
/// # Errors
///
/// Returns [`MergeError::CellOverlap`] if both patches modify the same cell,
/// [`MergeError::HeaderConflict`] if both have header mutations, or
/// [`MergeError::RawXorForbiddenForStructuredPage`] if raw XOR is used on
/// structured pages.
pub fn merge_structured_patches(
    patch_a: &StructuredPagePatch,
    patch_b: &StructuredPagePatch,
    page_kind: MergePageKind,
) -> Result<StructuredPagePatch, MergeError> {
    // Validate no raw XOR on structured pages
    if page_kind.is_sqlite_structured()
        && (!patch_a.raw_xor_ranges.is_empty() || !patch_b.raw_xor_ranges.is_empty())
    {
        return Err(MergeError::RawXorForbiddenForStructuredPage);
    }

    // Header ops: non-commutative — reject if both have mutations
    if !patch_a.header_ops.is_empty() && !patch_b.header_ops.is_empty() {
        return Err(MergeError::HeaderConflict);
    }

    // Free-space ops: safely mergeable, since the page will be fully repacked
    // using canonical layout anyway. We just take the union.

    // Check cell disjointness
    let a_digests: std::collections::HashSet<[u8; 16]> = patch_a
        .cell_ops
        .iter()
        .map(|op| op.cell_key_digest)
        .collect();

    for op_b in &patch_b.cell_ops {
        if a_digests.contains(&op_b.cell_key_digest) {
            return Err(MergeError::CellOverlap {
                cell_key_digest: op_b.cell_key_digest,
            });
        }
    }

    // Compose: union of cell ops, take header ops from whichever has them
    let mut merged = StructuredPagePatch {
        header_ops: if patch_a.header_ops.is_empty() {
            patch_b.header_ops.clone()
        } else {
            patch_a.header_ops.clone()
        },
        cell_ops: patch_a.cell_ops.clone(),
        free_ops: patch_a.free_ops.clone(),
        raw_xor_ranges: Vec::new(),
    };
    merged.cell_ops.extend(patch_b.cell_ops.clone());

    for op in &patch_b.free_ops {
        if !merged.free_ops.contains(op) {
            merged.free_ops.push(op.clone());
        }
    }

    Ok(merged)
}

// ---------------------------------------------------------------------------
// Apply phase: apply patch to parsed page
// ---------------------------------------------------------------------------

/// Apply a `StructuredPagePatch` to a `ParsedPage`, producing a new cell list.
///
/// # Errors
///
/// Currently infallible but returns `Result` for future extensibility.
pub fn apply_patch<'a>(
    base: &ParsedPage<'a>,
    patch: &'a StructuredPagePatch,
) -> Result<Vec<ParsedCell<'a>>, MergeError> {
    // Build mutable cell map keyed by digest
    let mut cell_map: BTreeMap<[u8; 16], ParsedCell<'a>> = base
        .cells
        .iter()
        .map(|c| (c.cell_key_digest, c.clone()))
        .collect();

    for op in &patch.cell_ops {
        match &op.kind {
            CellOpKind::Insert { cell_bytes } => {
                // Extract rowid from cell bytes for table pages
                let rowid = if base.page_type.is_table() {
                    extract_rowid_from_cell(cell_bytes, base.page_type)
                } else {
                    None
                };
                cell_map.insert(
                    op.cell_key_digest,
                    ParsedCell {
                        cell_key_digest: op.cell_key_digest,
                        cell_bytes,
                        rowid,
                    },
                );
            }
            CellOpKind::Delete => {
                cell_map.remove(&op.cell_key_digest);
            }
            CellOpKind::Replace { new_cell_bytes } => {
                if let Some(cell) = cell_map.get_mut(&op.cell_key_digest) {
                    cell.cell_bytes = new_cell_bytes.as_slice();
                    if base.page_type.is_table() {
                        cell.rowid = extract_rowid_from_cell(new_cell_bytes, base.page_type);
                    }
                }
                // If cell not found, Replace is a no-op (defensive)
            }
        }
    }

    // Return cells sorted by rowid (table) or key bytes (index) for canonical order
    let usable = base.page_size.usable(base.reserved_per_page);
    let mut cells: Vec<ParsedCell<'a>> = cell_map.into_values().collect();
    cells.sort_by(|a, b| match (a.rowid, b.rowid) {
        (Some(ra), Some(rb)) => ra.cmp(&rb),
        (None, None) => {
            let key_a = extract_index_key_from_cell(a.cell_bytes, base.page_type, usable);
            let key_b = extract_index_key_from_cell(b.cell_bytes, base.page_type, usable);
            key_a.cmp(key_b)
        }
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
    });

    Ok(cells)
}

/// Extract the index key bytes (payload) from an index cell.
fn extract_index_key_from_cell(cell_bytes: &[u8], page_type: BTreePageType, usable: u32) -> &[u8] {
    match page_type {
        BTreePageType::LeafIndex => {
            if let Some((payload_size, n1)) = fsqlite_types::serial_type::read_varint(cell_bytes) {
                let local_payload = compute_local_payload_size(payload_size, usable, false);
                let payload_start = n1;
                let payload_end = (n1 + local_payload as usize).min(cell_bytes.len());
                return &cell_bytes[payload_start..payload_end];
            }
        }
        BTreePageType::InteriorIndex if cell_bytes.len() >= 4 => {
            if let Some((payload_size, n1)) =
                fsqlite_types::serial_type::read_varint(&cell_bytes[4..])
            {
                let local_payload = compute_local_payload_size(payload_size, usable, false);
                let payload_start = 4 + n1;
                let payload_end = (payload_start + local_payload as usize).min(cell_bytes.len());
                return &cell_bytes[payload_start..payload_end];
            }
        }
        _ => {}
    }
    &[]
}

/// Extract rowid from raw cell bytes.
fn extract_rowid_from_cell(cell_bytes: &[u8], page_type: BTreePageType) -> Option<i64> {
    match page_type {
        BTreePageType::LeafTable => {
            let (_, n1) = fsqlite_types::serial_type::read_varint(cell_bytes)?;
            let (rowid_u64, _) = fsqlite_types::serial_type::read_varint(&cell_bytes[n1..])?;
            #[allow(clippy::cast_possible_wrap)]
            Some(rowid_u64 as i64)
        }
        BTreePageType::InteriorTable => {
            if cell_bytes.len() < 4 {
                return None;
            }
            let (rowid_u64, _) = fsqlite_types::serial_type::read_varint(&cell_bytes[4..])?;
            #[allow(clippy::cast_possible_wrap)]
            Some(rowid_u64 as i64)
        }
        BTreePageType::LeafIndex | BTreePageType::InteriorIndex => None,
    }
}

// ---------------------------------------------------------------------------
// Repack phase (§5.10.3 normative: canonical repacker)
// ---------------------------------------------------------------------------

/// Repack a cell list into canonical B-tree page bytes.
///
/// The repacker MUST be canonical: `repack(parse(bytes))` yields a stable
/// layout across processes and replays for equivalent semantic content.
///
/// Layout strategy: cells are packed from the end of the page toward the
/// cell pointer array, in sorted order. No fragmented free bytes.
///
/// # Errors
///
/// Returns [`MergeError::PageOverflow`] if cells don't fit in the page.
pub fn repack_btree_page(
    cells: &[ParsedCell<'_>],
    page_type: BTreePageType,
    page_size: PageSize,
    reserved_per_page: u8,
    is_page1: bool,
    right_most_child: Option<PageNumber>,
) -> Result<Vec<u8>, MergeError> {
    let size = page_size.as_usize();
    let usable = page_size.usable(reserved_per_page) as usize;
    let header_offset = if is_page1 { 100 } else { 0 };
    let header_size: usize = if page_type.is_leaf() { 8 } else { 12 };
    let ptr_array_start = header_offset + header_size;
    let cell_count = cells.len();
    let ptr_array_end = ptr_array_start + cell_count * 2;

    // Calculate total cell content size
    let total_cell_bytes: usize = cells.iter().map(|c| c.cell_bytes.len()).sum();

    // Cell content area starts from `usable` and grows downward
    let cell_content_start = usable.saturating_sub(total_cell_bytes);
    if cell_content_start < ptr_array_end {
        return Err(MergeError::PageOverflow {
            required_bytes: total_cell_bytes + ptr_array_end,
            available_bytes: usable,
        });
    }

    let mut page = vec![0u8; size];

    // Write page type byte
    page[header_offset] = page_type as u8;

    // No freeblocks
    page[header_offset + 1] = 0;
    page[header_offset + 2] = 0;

    // Cell count
    let cc = u16::try_from(cell_count).map_err(|_| MergeError::PageOverflow {
        required_bytes: cell_count,
        available_bytes: 65535,
    })?;
    let cc_bytes = cc.to_be_bytes();
    page[header_offset + 3] = cc_bytes[0];
    page[header_offset + 4] = cc_bytes[1];

    // Cell content start
    #[allow(clippy::cast_possible_truncation)]
    let ccs_raw = if cell_content_start == 65536 {
        0u16
    } else {
        u16::try_from(cell_content_start).unwrap_or(0)
    };
    let ccs_be = ccs_raw.to_be_bytes();
    page[header_offset + 5] = ccs_be[0];
    page[header_offset + 6] = ccs_be[1];

    // Fragmented free bytes = 0 (canonical layout)
    page[header_offset + 7] = 0;

    // Right-most child for interior pages
    if let Some(child) = right_most_child
        && page_type.is_interior()
    {
        let child_bytes = child.get().to_be_bytes();
        page[header_offset + 8] = child_bytes[0];
        page[header_offset + 9] = child_bytes[1];
        page[header_offset + 10] = child_bytes[2];
        page[header_offset + 11] = child_bytes[3];
    }

    // Write cells from end of page, and cell pointers
    let mut write_offset = usable;
    for (i, cell) in cells.iter().enumerate() {
        let cell_len = cell.cell_bytes.len();
        write_offset -= cell_len;

        // Write cell bytes
        page[write_offset..write_offset + cell_len].copy_from_slice(cell.cell_bytes);

        // Write cell pointer
        #[allow(clippy::cast_possible_truncation)]
        let ptr = write_offset as u16;
        let ptr_bytes = ptr.to_be_bytes();
        let ptr_offset = ptr_array_start + i * 2;
        page[ptr_offset] = ptr_bytes[0];
        page[ptr_offset + 1] = ptr_bytes[1];
    }

    Ok(page)
}

// ---------------------------------------------------------------------------
// §5.10.4 Safety Ladder
// ---------------------------------------------------------------------------

/// Result of the commit-time merge ladder evaluation.
#[derive(Debug, Clone, PartialEq)]
pub enum MergeLadderResult {
    /// Level 1: Base unchanged since snapshot — no merge needed.
    NoConflict,
    /// Level 2: Deterministic rebase succeeded.
    RebaseSucceeded {
        /// The rebased intent ops.
        rebased_ops: Vec<fsqlite_types::IntentOpKind>,
    },
    /// Level 3: Cell-disjoint structured page patch merge succeeded.
    StructuredMergeSucceeded {
        /// The merged page bytes.
        merged_page: Vec<u8>,
    },
    /// Level 4: Cell overlap — `SQLITE_BUSY_SNAPSHOT`.
    AbortBusySnapshot,
}

/// Execute the commit-time merge ladder (§5.10.4) for a single page.
///
/// The ladder is strict: we only take merges we can justify.
///
/// 1. Base unchanged since snapshot → OK (no merge needed).
/// 2. Schema epoch check → abort `SQLITE_SCHEMA` if mismatch.
/// 3. Deterministic rebase replay (preferred).
/// 4. Structured page patch merge (if ops are disjoint by semantic key).
/// 5. Abort/retry (`SQLITE_BUSY_SNAPSHOT`).
///
/// # Errors
///
/// Returns [`MergeError::SchemaEpochMismatch`] if the schema epoch changed,
/// or propagates errors from the parse/merge/repack pipeline.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub fn evaluate_merge_ladder(
    policy: WriteMergePolicy,
    base_page: &[u8],
    committed_page: &[u8],
    txn_page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
    is_page1: bool,
    page_kind: MergePageKind,
    btree_ref: BtreeRef,
    snapshot_schema_epoch: u64,
    current_schema_epoch: u64,
    intent_log: Option<&[IntentOp]>,
    base_row_reader: Option<&dyn BaseRowReader>,
    schema_lookup: Option<&dyn RebaseSchemaLookup>,
) -> Result<MergeLadderResult, MergeError> {
    // Level 1: No conflict — base unchanged
    if base_page == committed_page {
        info!(
            ladder_step = "level1",
            result = "no_conflict",
            "merge_ladder: base unchanged since snapshot"
        );
        return Ok(MergeLadderResult::NoConflict);
    }

    // Policy OFF → always abort
    if policy == WriteMergePolicy::Off {
        info!(
            ladder_step = "off",
            result = "abort",
            reason = "policy OFF",
            "merge_ladder: policy OFF — skipping all merge attempts"
        );
        return Ok(MergeLadderResult::AbortBusySnapshot);
    }

    // Schema epoch check (required before any merge attempt)
    if snapshot_schema_epoch != current_schema_epoch {
        info!(
            ladder_step = "schema_check",
            result = "abort",
            reason = "schema epoch mismatch",
            expected = snapshot_schema_epoch,
            actual = current_schema_epoch,
            "merge_ladder: schema epoch mismatch"
        );
        return Err(MergeError::SchemaEpochMismatch {
            expected: snapshot_schema_epoch,
            actual: current_schema_epoch,
        });
    }

    // Level 2: Deterministic rebase (preferred)
    if let (Some(log), Some(reader), Some(schema)) = (intent_log, base_row_reader, schema_lookup)
        && !log.is_empty()
    {
        let eligibility = check_rebase_eligibility(log);
        if matches!(
            eligibility,
            crate::deterministic_rebase::RebaseEligibility::Eligible
        ) {
            let snapshot =
                Snapshot::new(CommitSeq::new(0), SchemaEpoch::new(snapshot_schema_epoch));
            let no_unique = crate::index_regen::NoOpUniqueChecker;
            if let Ok(result) = deterministic_rebase(log, snapshot, reader, schema, &no_unique) {
                info!(
                    ladder_step = "level2",
                    result = "merge",
                    reason = "deterministic rebase succeeded",
                    rebased_op_count = result.rebased_ops.len(),
                    "merge_ladder: deterministic rebase succeeded"
                );
                return Ok(MergeLadderResult::RebaseSucceeded {
                    rebased_ops: result.rebased_ops,
                });
            }
            // Rebase failed — fall through to Level 3
        }
    }

    // Level 3: Structured page patch merge (cell-disjoint)
    if page_kind.is_sqlite_structured() {
        let base_parsed =
            parse_btree_page(base_page, page_size, reserved_per_page, is_page1, btree_ref)?;
        let committed_parsed = parse_btree_page(
            committed_page,
            page_size,
            reserved_per_page,
            is_page1,
            btree_ref,
        )?;
        let txn_parsed =
            parse_btree_page(txn_page, page_size, reserved_per_page, is_page1, btree_ref)?;

        let patch_committed = diff_parsed_pages(&base_parsed, &committed_parsed)?;
        let patch_txn = diff_parsed_pages(&base_parsed, &txn_parsed)?;

        debug!(
            committed_cell_ops = patch_committed.cell_ops.len(),
            txn_cell_ops = patch_txn.cell_ops.len(),
            "merge_ladder: attempting cell-level structured merge"
        );

        match merge_structured_patches(&patch_committed, &patch_txn, page_kind) {
            Ok(merged_patch) => {
                debug!(
                    merged_cell_ops = merged_patch.cell_ops.len(),
                    "merge_ladder: patch merge succeeded, applying"
                );
                let merged_cells = apply_patch(&base_parsed, &merged_patch)?;
                let mut merged_page = repack_btree_page(
                    &merged_cells,
                    base_parsed.page_type,
                    page_size,
                    reserved_per_page,
                    is_page1,
                    base_parsed.header.right_most_child,
                )?;

                if is_page1 {
                    merged_page[0..100].copy_from_slice(&committed_page[0..100]);
                }

                info!(
                    ladder_step = "level3",
                    result = "merge",
                    reason = "cell-disjoint physical merge",
                    cell_count = merged_cells.len(),
                    "merge_ladder: structured merge succeeded"
                );
                return Ok(MergeLadderResult::StructuredMergeSucceeded { merged_page });
            }
            Err(MergeError::CellOverlap { cell_key_digest }) => {
                info!(
                    ladder_step = "level4",
                    result = "abort",
                    reason = "cell overlap",
                    digest = ?cell_key_digest,
                    "merge_ladder: cell overlap — SQLITE_BUSY_SNAPSHOT"
                );
                return Ok(MergeLadderResult::AbortBusySnapshot);
            }
            Err(e) => return Err(e),
        }
    }

    // Level 4: No safe merge found
    info!(
        ladder_step = "level4",
        result = "abort",
        reason = "no safe merge found for unstructured page",
        "merge_ladder: abort — no safe merge available"
    );
    Ok(MergeLadderResult::AbortBusySnapshot)
}

// ---------------------------------------------------------------------------
// Fast sorted-rowid LeafTable (0x0D) diff and 3-way safe merge (GH#549)
// ---------------------------------------------------------------------------

/// Lightweight cell slice parsed from a non-page-1 `LeafTable` (`0x0D`) page
/// without cryptographic hashing or heap copies.
#[derive(Debug, Clone, Copy)]
struct RawLeafTableCell<'a> {
    rowid: i64,
    cell_bytes: &'a [u8],
    has_overflow: bool,
}

/// Outcome of [`merge_leaf_table_pages_safe`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeafTableFastMergeOutcome {
    /// Base page equals committed page — no peer drift occurred.
    NoConflict {
        /// Exact rowids inserted, modified, or deleted by this transaction.
        txn_changed_rowids: Vec<i64>,
    },
    /// Cell-disjoint 3-way merge succeeded with a canonical repacked `0x0D` page.
    Merged {
        /// Canonical repacked `LeafTable` page bytes (byte-identical to [`repack_btree_page`]).
        merged_page: Vec<u8>,
        /// Exact rowids inserted, modified, or deleted by this transaction.
        txn_changed_rowids: Vec<i64>,
    },
    /// A mutated cell (committed or txn) spans an overflow page chain; fail closed.
    OverflowCell,
    /// Transaction cell mutations exceeded `max_txn_cell_ops`; fail closed.
    IntentBudgetExceeded,
    /// Non-`0x0D` page or non-strictly-monotonic rowid order; fail closed.
    UnsupportedLayout,
    /// The cells are disjoint, but the merged leaf could break the tree around
    /// it; fail closed. Either it would hold no cell, which stock SQLite reads
    /// as corruption below the root, or this transaction added a row before the
    /// first row of the committed page. A peer that rebalanced the leaf may
    /// have moved that range to the left neighbour, and the pager's route
    /// check follows only a page's largest key.
    TreeShape,
}

/// Parse non-page-1 `LeafTable` (`0x0D`) cells in cell-pointer order without
/// hashing. Returns `Ok(None)` if the page is not a valid non-page-1 `0x0D`
/// page or if cell rowids are not strictly ascending.
fn parse_raw_leaf_table_cells(
    page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
) -> Result<Option<Vec<RawLeafTableCell<'_>>>, MergeError> {
    let Some(pointers) = raw_leaf_table_cell_pointers(page, page_size, reserved_per_page)? else {
        return Ok(None);
    };
    let usable = page_size.usable(reserved_per_page) as usize;
    let every_cell = 0..pointers.len();
    parse_raw_leaf_table_cells_at(page, usable, pointers, std::slice::from_ref(&every_cell))
}

/// The cell pointers of a non-page-1 `LeafTable` (`0x0D`) page, `Ok(None)` for
/// any other page.
fn raw_leaf_table_cell_pointers(
    page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
) -> Result<Option<&[[u8; 2]]>, MergeError> {
    let size = page_size.as_usize();
    if page.len() != size || page.first() != Some(&0x0D) {
        return Ok(None);
    }
    let usable = page_size.usable(reserved_per_page) as usize;
    if usable > size || usable < 8 {
        return Ok(None);
    }
    let cell_count = usize::from(u16::from_be_bytes([page[3], page[4]]));
    let ptr_array_end = 8usize.saturating_add(cell_count.saturating_mul(2));
    if ptr_array_end > usable {
        return Err(MergeError::InvalidPageBuffer);
    }
    Ok(Some(page[8..ptr_array_end].as_chunks::<2>().0))
}

/// Parse the cells at `positions` among a leaf's cell `pointers`. Returns
/// `Ok(None)` if their rowids are not strictly ascending.
fn parse_raw_leaf_table_cells_at<'a>(
    page: &'a [u8],
    usable: usize,
    pointers: &[[u8; 2]],
    positions: &[std::ops::Range<usize>],
) -> Result<Option<Vec<RawLeafTableCell<'a>>>, MergeError> {
    let ptr_array_end = 8 + pointers.len() * 2;
    let mut cells = Vec::with_capacity(positions.iter().map(ExactSizeIterator::len).sum());
    let mut prev_rowid: Option<i64> = None;
    let usable_u32 = u32::try_from(usable).unwrap_or(u32::MAX);

    for i in positions.iter().cloned().flatten() {
        let cell_offset = usize::from(cell_pointer_offset(pointers[i]));
        if cell_offset >= usable || cell_offset < ptr_array_end {
            return Err(MergeError::PageParseError(format!(
                "cell pointer {i} out of bounds: {cell_offset}"
            )));
        }
        let data = &page[cell_offset..usable];
        let (payload_size, n1) =
            fsqlite_types::serial_type::read_varint(data).ok_or(MergeError::InvalidPageBuffer)?;
        let (rowid_u64, n2) = fsqlite_types::serial_type::read_varint(&data[n1..])
            .ok_or(MergeError::InvalidPageBuffer)?;
        #[allow(clippy::cast_possible_wrap)]
        let rowid = rowid_u64 as i64;
        if let Some(prev) = prev_rowid
            && rowid <= prev
        {
            return Ok(None);
        }
        prev_rowid = Some(rowid);

        let local_payload = compute_local_payload_size(payload_size, usable_u32, true);
        let has_overflow = payload_size > u64::from(local_payload);
        let total_cell_size = n1 + n2 + local_payload as usize + if has_overflow { 4 } else { 0 };
        if total_cell_size > data.len() {
            return Err(MergeError::InvalidPageBuffer);
        }

        cells.push(RawLeafTableCell {
            rowid,
            cell_bytes: &data[..total_cell_size],
            has_overflow,
        });
    }

    Ok(Some(cells))
}

/// Positions among the cell pointers of a page, as ascending ranges.
type CellPositions = smallvec::SmallVec<[std::ops::Range<usize>; 6]>;

fn cell_pointer_offset(pointer: [u8; 2]) -> u16 {
    u16::from_be_bytes(pointer)
}

/// From the lowest to the highest offset the `pointers` name.
fn cell_pointer_span(pointers: &[[u8; 2]]) -> std::ops::Range<u16> {
    let offsets = pointers.iter().map(|pointer| cell_pointer_offset(*pointer));
    let (lowest, highest) = offsets.fold((u16::MAX, 0), |(lowest, highest), offset| {
        (offset.min(lowest), offset.max(highest))
    });
    lowest..highest
}

/// The cells of two images of a leaf that need a look to tell which rows
/// differ, for each image.
///
/// A change of one row leaves most cells where they were, and a removal that
/// closes its gap moves the others together. So a cell is kept if both images
/// point to the same offset at its place, counted from the front of their cell
/// pointers, or to offsets one common distance apart at its place counted from
/// the back. A kept cell that [`cells_in_changed_bytes`] does not name is the
/// same row with the same bytes in both images, and neither list names it.
fn cells_that_may_differ(
    base_page: &[u8],
    base: &[[u8; 2]],
    txn_page: &[u8],
    txn: &[[u8; 2]],
) -> (CellPositions, CellPositions) {
    let shorter = base.len().min(txn.len());
    let mut front = equal_cell_pointers(base, txn);
    let moved = match (base.last(), txn.last()) {
        (Some(base), Some(txn)) => {
            cell_pointer_offset(*txn).wrapping_sub(cell_pointer_offset(*base))
        }
        _ => 0,
    };
    let mut back = cell_pointers_moved_together(base, txn, moved);
    if moved != 0 && front + back > shorter {
        // Both ways of counting fit some cells. Rows of one size do that: with
        // one of them gone the pointers stay as they are, but behind the gap
        // each now names the next row. So the cells counted from the front end
        // where the bytes begin to differ.
        let first = shorter - back;
        front = first + cells_above_changed_bytes(base_page, txn_page, &base[first..front]);
    }
    back = back.min(shorter - front);
    let (base_back, txn_back) = (base.len() - back, txn.len() - back);

    let (mut in_base, mut in_txn) = (CellPositions::new(), CellPositions::new());
    for at in cells_in_changed_bytes(base_page, txn_page, &base[..front], 0) {
        in_base.push(at.clone());
        in_txn.push(at);
    }
    in_base.push(front..base_back);
    in_txn.push(front..txn_back);
    for at in cells_in_changed_bytes(base_page, txn_page, &base[base_back..], moved) {
        in_base.push(base_back + at.start..base_back + at.end);
        in_txn.push(txn_back + at.start..txn_back + at.end);
    }
    (in_base, in_txn)
}

/// Cell pointers compared at a time. A leaf of small rows has hundreds.
const POINTER_BLOCK: usize = 32;

/// How many cell pointers are the same in both images, from the front.
fn equal_cell_pointers(base: &[[u8; 2]], txn: &[[u8; 2]]) -> usize {
    let (base_blocks, _) = base.as_chunks::<POINTER_BLOCK>();
    let (txn_blocks, _) = txn.as_chunks::<POINTER_BLOCK>();
    let blocks = base_blocks.iter().zip(txn_blocks);
    let equal = blocks.take_while(|(base, txn)| base == txn).count() * POINTER_BLOCK;
    let rest = base[equal..].iter().zip(&txn[equal..]);
    equal + rest.take_while(|(base, txn)| base == txn).count()
}

/// How many cell pointers lie `moved` bytes further on in the transaction's
/// image, from the back.
fn cell_pointers_moved_together(base: &[[u8; 2]], txn: &[[u8; 2]], moved: u16) -> usize {
    let has_moved = |base: &[u8; 2], txn: &[u8; 2]| {
        cell_pointer_offset(*txn).wrapping_sub(cell_pointer_offset(*base)) == moved
    };
    let (_, base_blocks) = base.as_rchunks::<POINTER_BLOCK>();
    let (_, txn_blocks) = txn.as_rchunks::<POINTER_BLOCK>();
    let blocks = base_blocks.iter().rev().zip(txn_blocks.iter().rev());
    // Without an early exit in a block, the compiler compares several at once.
    let have_moved = blocks.take_while(|(base, txn)| {
        let pairs = base.iter().zip(txn.iter());
        pairs.fold(true, |all, (base, txn)| all & has_moved(base, txn))
    });
    let together = have_moved.count() * POINTER_BLOCK;
    let base_rest = base[..base.len() - together].iter().rev();
    let txn_rest = txn[..txn.len() - together].iter().rev();
    let rest = base_rest.zip(txn_rest);
    together + rest.take_while(|(base, txn)| has_moved(base, txn)).count()
}

/// How many of the cells that both images point to, from the front, start above
/// the last byte that differs below the highest of them.
fn cells_above_changed_bytes(base_page: &[u8], txn_page: &[u8], kept: &[[u8; 2]]) -> usize {
    const BLOCK: usize = 64;

    fn last_difference(base: &[u8], txn: &[u8]) -> Option<usize> {
        base.iter().zip(txn).rposition(|(base, txn)| base != txn)
    }

    let span = cell_pointer_span(kept);
    let bytes = usize::from(span.start)..usize::from(span.end);
    let (Some(base), Some(txn)) = (base_page.get(bytes.clone()), txn_page.get(bytes.clone()))
    else {
        return kept.len();
    };
    let (base_head, base_blocks) = base.as_rchunks::<BLOCK>();
    let (txn_head, txn_blocks) = txn.as_rchunks::<BLOCK>();
    let block = base_blocks
        .iter()
        .zip(txn_blocks)
        .rposition(|(base, txn)| base != txn);
    let differs_at = match block {
        Some(block) => last_difference(&base_blocks[block], &txn_blocks[block])
            .map(|at| base_head.len() + block * BLOCK + at),
        None => last_difference(base_head, txn_head),
    };
    let Some(differs_at) = differs_at else {
        return kept.len();
    };
    let differs_at = bytes.start + differs_at;
    let offsets = kept.iter().map(|pointer| cell_pointer_offset(*pointer));
    offsets
        .take_while(|offset| usize::from(*offset) > differs_at)
        .count()
}

/// Which of the `kept` cells of the base image, by position, may hold other
/// bytes in the transaction's image, where each lies `moved` bytes further on.
///
/// Cells do not overlap, so each ends before the next one starts, and a run of
/// differing blocks can reach only into the cells that start in it and into the
/// last one that starts before it. Nothing shows where the cell that starts
/// last ends: it is always named.
fn cells_in_changed_bytes(
    base_page: &[u8],
    txn_page: &[u8],
    kept: &[[u8; 2]],
    moved: u16,
) -> CellPositions {
    const BLOCK: usize = 64;
    const MAX_RUNS: usize = 4;

    let mut named = CellPositions::new();
    if kept.is_empty() {
        return named;
    }
    let std::ops::Range { start, end } = cell_pointer_span(kept);
    let in_base = usize::from(start)..usize::from(end);
    let in_txn = usize::from(start.wrapping_add(moved))..usize::from(end.wrapping_add(moved));
    let (Some(base_bytes), Some(txn_bytes)) = (base_page.get(in_base), txn_page.get(in_txn)) else {
        // A pointer out of the page: the parse reports it.
        named.push(0..kept.len());
        return named;
    };
    let mut offsets = kept.iter().map(|pointer| cell_pointer_offset(*pointer));
    if base_bytes == txn_bytes {
        named.extend(
            offsets
                .position(|offset| offset == end)
                .map(|at| at..at + 1),
        );
        return named;
    }

    // The last run takes in all that would make one run too many, with what
    // lies between.
    let mut runs: smallvec::SmallVec<[std::ops::Range<usize>; MAX_RUNS]> =
        smallvec::SmallVec::new();
    let (base_blocks, base_tail) = base_bytes.as_chunks::<BLOCK>();
    let (txn_blocks, txn_tail) = txn_bytes.as_chunks::<BLOCK>();
    let blocks = base_blocks.iter().zip(txn_blocks).map(|(a, b)| a != b);
    let differs = blocks.chain(std::iter::once(base_tail != txn_tail));
    for (block, _) in differs.enumerate().filter(|(_, differs)| *differs) {
        let from = usize::from(start) + block * BLOCK;
        let is_full = runs.len() == MAX_RUNS;
        match runs.last_mut() {
            Some(run) if is_full || run.end == from => run.end = from + BLOCK,
            _ => runs.push(from..from + BLOCK),
        }
    }
    for run in &mut runs {
        let before = offsets.clone().map(usize::from);
        let before = before.filter(|offset| *offset < run.start).max();
        run.start = before.unwrap_or(run.start);
    }
    for (at, offset) in offsets.enumerate() {
        if offset == end || runs.iter().any(|run| run.contains(&usize::from(offset))) {
            match named.last_mut() {
                Some(cells) if cells.end == at => cells.end += 1,
                _ => named.push(at..at + 1),
            }
        }
    }
    named
}

/// Canonical repacker for sorted leaf cell slices, matching [`repack_btree_page`]
/// byte-for-byte without intermediate `ParsedCell` structs.
fn repack_leaf_slices_canonical(
    page_type: BTreePageType,
    cells: &[&[u8]],
    page_size: PageSize,
    reserved_per_page: u8,
) -> Result<Vec<u8>, MergeError> {
    let size = page_size.as_usize();
    let usable = page_size.usable(reserved_per_page) as usize;
    let ptr_array_start = 8usize;
    let cell_count = cells.len();
    let ptr_array_end = ptr_array_start + cell_count * 2;
    let total_cell_bytes: usize = cells.iter().map(|c| c.len()).sum();
    let cell_content_start = usable.saturating_sub(total_cell_bytes);
    if cell_content_start < ptr_array_end {
        return Err(MergeError::PageOverflow {
            required_bytes: total_cell_bytes + ptr_array_end,
            available_bytes: usable,
        });
    }

    let mut page = vec![0u8; size];
    page[0] = page_type as u8;
    let cc = u16::try_from(cell_count).map_err(|_| MergeError::PageOverflow {
        required_bytes: cell_count,
        available_bytes: 65535,
    })?;
    let cc_bytes = cc.to_be_bytes();
    page[3] = cc_bytes[0];
    page[4] = cc_bytes[1];

    let ccs_raw = if cell_content_start == 65536 {
        0u16
    } else {
        u16::try_from(cell_content_start).unwrap_or(0)
    };
    let ccs_be = ccs_raw.to_be_bytes();
    page[5] = ccs_be[0];
    page[6] = ccs_be[1];

    let mut write_offset = usable;
    for (i, cell_bytes) in cells.iter().enumerate() {
        let cell_len = cell_bytes.len();
        write_offset -= cell_len;
        page[write_offset..write_offset + cell_len].copy_from_slice(cell_bytes);
        #[allow(clippy::cast_possible_truncation)]
        let ptr_bytes = (write_offset as u16).to_be_bytes();
        let ptr_offset = ptr_array_start + i * 2;
        page[ptr_offset] = ptr_bytes[0];
        page[ptr_offset + 1] = ptr_bytes[1];
    }

    Ok(page)
}

/// Diff two non-page-1 `LeafTable` (`0x0D`) pages in a single sorted-rowid pass
/// without BLAKE3 hashing or hash maps (GH#549).
///
/// The pass parses only the cells that may differ, so a commit that changed one
/// row of a leaf does not pay for all of its rows.
///
/// Returns `Ok(Some(changed_rowids))` when both pages are non-page-1 `0x0D`
/// pages, the parsed cells have strictly ascending rowids and no mutated cell
/// uses an overflow chain; returns `Ok(None)` to fail closed on any unsupported
/// layout or overflow mutation.
pub fn diff_leaf_table_changed_rowids_no_overflow(
    base_page: &[u8],
    txn_page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
) -> Result<Option<Vec<i64>>, MergeError> {
    if base_page == txn_page {
        return Ok(Some(Vec::new()));
    }
    let Some(base) = raw_leaf_table_cell_pointers(base_page, page_size, reserved_per_page)? else {
        return Ok(None);
    };
    let Some(txn) = raw_leaf_table_cell_pointers(txn_page, page_size, reserved_per_page)? else {
        return Ok(None);
    };
    let usable = page_size.usable(reserved_per_page) as usize;
    let (base_at, txn_at) = cells_that_may_differ(base_page, base, txn_page, txn);
    let Some(base_cells) = parse_raw_leaf_table_cells_at(base_page, usable, base, &base_at)? else {
        return Ok(None);
    };
    let Some(txn_cells) = parse_raw_leaf_table_cells_at(txn_page, usable, txn, &txn_at)? else {
        return Ok(None);
    };

    let mut changed = Vec::new();
    let mut bi = 0usize;
    let mut ti = 0usize;
    while bi < base_cells.len() || ti < txn_cells.len() {
        match (base_cells.get(bi), txn_cells.get(ti)) {
            (Some(bc), Some(tc)) => match bc.rowid.cmp(&tc.rowid) {
                std::cmp::Ordering::Equal => {
                    if bc.cell_bytes != tc.cell_bytes {
                        if bc.has_overflow || tc.has_overflow {
                            return Ok(None);
                        }
                        changed.push(bc.rowid);
                    }
                    bi += 1;
                    ti += 1;
                }
                std::cmp::Ordering::Less => {
                    if bc.has_overflow {
                        return Ok(None);
                    }
                    changed.push(bc.rowid);
                    bi += 1;
                }
                std::cmp::Ordering::Greater => {
                    if tc.has_overflow {
                        return Ok(None);
                    }
                    changed.push(tc.rowid);
                    ti += 1;
                }
            },
            (Some(bc), None) => {
                if bc.has_overflow {
                    return Ok(None);
                }
                changed.push(bc.rowid);
                bi += 1;
            }
            (None, Some(tc)) => {
                if tc.has_overflow {
                    return Ok(None);
                }
                changed.push(tc.rowid);
                ti += 1;
            }
            (None, None) => break,
        }
    }

    Ok(Some(changed))
}

/// Perform a single-pass sorted-rowid 3-way safe merge of non-page-1 `LeafTable`
/// (`0x0D`) pages without BLAKE3 hashing, hash maps, or redundant parses (GH#549).
///
/// Produces canonical repacked page bytes identical to [`evaluate_merge_ladder`]
/// under [`WriteMergePolicy::Safe`] while also enforcing `max_txn_cell_ops` and
/// refusing overflow-cell mutations and overlapping cell writes.
///
/// # Errors
///
/// Returns [`MergeError::CellOverlap`] if both `committed_page` and `txn_page`
/// modified the same rowid, [`MergeError::PageOverflow`] if the merged cells
/// exceed usable page capacity, or parse errors on corrupt page buffers.
#[allow(clippy::too_many_lines)]
pub fn merge_leaf_table_pages_safe(
    base_page: &[u8],
    committed_page: &[u8],
    txn_page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
    btree_ref: BtreeRef,
    max_txn_cell_ops: usize,
) -> Result<LeafTableFastMergeOutcome, MergeError> {
    if base_page == committed_page {
        let Some(changed) = diff_leaf_table_changed_rowids_no_overflow(
            base_page,
            txn_page,
            page_size,
            reserved_per_page,
        )?
        else {
            return Ok(LeafTableFastMergeOutcome::OverflowCell);
        };
        if changed.len() > max_txn_cell_ops {
            return Ok(LeafTableFastMergeOutcome::IntentBudgetExceeded);
        }
        return Ok(LeafTableFastMergeOutcome::NoConflict {
            txn_changed_rowids: changed,
        });
    }

    let Some(base_cells) = parse_raw_leaf_table_cells(base_page, page_size, reserved_per_page)?
    else {
        return Ok(LeafTableFastMergeOutcome::UnsupportedLayout);
    };
    let Some(committed_cells) =
        parse_raw_leaf_table_cells(committed_page, page_size, reserved_per_page)?
    else {
        return Ok(LeafTableFastMergeOutcome::UnsupportedLayout);
    };
    let Some(txn_cells) = parse_raw_leaf_table_cells(txn_page, page_size, reserved_per_page)?
    else {
        return Ok(LeafTableFastMergeOutcome::UnsupportedLayout);
    };

    let mut merged_cells: Vec<&[u8]> =
        Vec::with_capacity(committed_cells.len().max(txn_cells.len()) + 4);
    let mut txn_changed_rowids = Vec::new();
    let mut bi = 0usize;
    let mut ci = 0usize;
    let mut ti = 0usize;

    while bi < base_cells.len() || ci < committed_cells.len() || ti < txn_cells.len() {
        let min_rowid = [
            base_cells.get(bi).map(|c| c.rowid),
            committed_cells.get(ci).map(|c| c.rowid),
            txn_cells.get(ti).map(|c| c.rowid),
        ]
        .into_iter()
        .flatten()
        .min()
        .expect("at least one cursor is in bounds");

        let b = base_cells.get(bi).filter(|c| c.rowid == min_rowid).copied();
        if b.is_some() {
            bi += 1;
        }
        let c = committed_cells
            .get(ci)
            .filter(|c| c.rowid == min_rowid)
            .copied();
        if c.is_some() {
            ci += 1;
        }
        let t = txn_cells.get(ti).filter(|c| c.rowid == min_rowid).copied();
        if t.is_some() {
            ti += 1;
        }

        let committed_changed = match (b, c) {
            (Some(bc), Some(cc)) => bc.cell_bytes != cc.cell_bytes,
            (None, None) => false,
            _ => true,
        };
        let txn_changed = match (b, t) {
            (Some(bc), Some(tc)) => bc.cell_bytes != tc.cell_bytes,
            (None, None) => false,
            _ => true,
        };

        if txn_changed {
            txn_changed_rowids.push(min_rowid);
            if txn_changed_rowids.len() > max_txn_cell_ops {
                return Ok(LeafTableFastMergeOutcome::IntentBudgetExceeded);
            }
            if b.is_some_and(|bc| bc.has_overflow) || t.is_some_and(|tc| tc.has_overflow) {
                return Ok(LeafTableFastMergeOutcome::OverflowCell);
            }
        }
        if committed_changed
            && (b.is_some_and(|bc| bc.has_overflow) || c.is_some_and(|cc| cc.has_overflow))
        {
            return Ok(LeafTableFastMergeOutcome::OverflowCell);
        }
        if committed_changed && txn_changed {
            return Err(MergeError::CellOverlap {
                cell_key_digest: table_rowid_digest(btree_ref, min_rowid),
            });
        }
        if txn_changed
            && b.is_none()
            && committed_cells
                .first()
                .is_none_or(|first| min_rowid < first.rowid)
        {
            return Ok(LeafTableFastMergeOutcome::TreeShape);
        }

        let winner = if txn_changed { t } else { c };
        if let Some(cell) = winner {
            merged_cells.push(cell.cell_bytes);
        }
    }
    if merged_cells.is_empty() {
        return Ok(LeafTableFastMergeOutcome::TreeShape);
    }

    let merged_page = repack_leaf_slices_canonical(
        BTreePageType::LeafTable,
        &merged_cells,
        page_size,
        reserved_per_page,
    )?;
    Ok(LeafTableFastMergeOutcome::Merged {
        merged_page,
        txn_changed_rowids,
    })
}

// ---------------------------------------------------------------------------
// Index leaves (bd-idxmg)
// ---------------------------------------------------------------------------

/// What an index says about its stored entries, each the record of the key
/// columns followed by the rowid.
pub trait IndexLeafOrder {
    /// The order of two entries in the index.
    fn compare(&self, lhs: &[u8], rhs: &[u8]) -> Ordering;

    /// Whether a UNIQUE index forbids it to hold both entries.
    fn same_unique_key(&self, lhs: &[u8], rhs: &[u8]) -> bool;
}

/// Why [`merge_leaf_index_pages_safe`] did not merge two versions of a leaf.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexLeafMergeRefusal {
    /// Both transactions changed the same entry.
    Overlap,
    /// The two together would put a UNIQUE key into the index twice.
    DuplicateKey,
    /// An entry on the page continues on overflow pages.
    OverflowCell,
    /// This transaction changed more entries than it may.
    IntentBudgetExceeded,
    /// No entry would be left on the leaf, which stock SQLite reads as
    /// corruption below the root.
    TreeShape,
    /// The entries of both do not fit on one page.
    NoRoom,
    /// Not three index leaves with their entries in the given order.
    UnsupportedLayout,
}

/// The two versions of an index leaf in one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedIndexLeaf {
    pub page: Vec<u8>,
    /// How many entries this transaction added, removed or replaced.
    pub changed_entries: usize,
    /// The first and the last entry on the page.
    pub first: Vec<u8>,
    pub last: Vec<u8>,
}

/// A cell of an index page whose entry lies on the page as a whole.
#[derive(Debug, Clone, Copy)]
struct RawIndexCell<'a> {
    entry: &'a [u8],
    /// All of the cell; on an interior page it begins with the left child.
    cell_bytes: &'a [u8],
}

/// The cells of an index page of type `page_type`, in cell-pointer order.
fn parse_raw_index_cells(
    page: &[u8],
    page_type: BTreePageType,
    page_size: PageSize,
    reserved_per_page: u8,
) -> Result<Vec<RawIndexCell<'_>>, IndexLeafMergeRefusal> {
    const LAYOUT: IndexLeafMergeRefusal = IndexLeafMergeRefusal::UnsupportedLayout;
    let (header_len, child_len) = match page_type {
        BTreePageType::LeafIndex => (8, 0),
        BTreePageType::InteriorIndex => (12, 4),
        _ => return Err(LAYOUT),
    };
    let usable = page_size.usable(reserved_per_page) as usize;
    if page.len() != page_size.as_usize()
        || page.first() != Some(&(page_type as u8))
        || usable > page.len()
    {
        return Err(LAYOUT);
    }
    let usable_u32 = u32::try_from(usable).map_err(|_| LAYOUT)?;
    let cell_count = usize::from(u16::from_be_bytes([page[3], page[4]]));
    let pointers = page
        .get(header_len..header_len + cell_count * 2)
        .ok_or(LAYOUT)?;

    let mut cells = Vec::with_capacity(cell_count);
    for pointer in pointers.as_chunks::<2>().0 {
        let offset = usize::from(u16::from_be_bytes(*pointer));
        if offset < header_len + cell_count * 2 {
            return Err(LAYOUT);
        }
        let cell = page.get(offset..usable).ok_or(LAYOUT)?;
        let (payload_size, varint_len) = cell
            .get(child_len..)
            .and_then(fsqlite_types::serial_type::read_varint)
            .ok_or(LAYOUT)?;
        let local = compute_local_payload_size(payload_size, usable_u32, false);
        if payload_size > u64::from(local) {
            return Err(IndexLeafMergeRefusal::OverflowCell);
        }
        let start = child_len + varint_len;
        let end = start + local as usize;
        cells.push(RawIndexCell {
            entry: cell.get(start..end).ok_or(LAYOUT)?,
            cell_bytes: &cell[..end],
        });
    }
    Ok(cells)
}

/// Merge what this transaction (`txn_page`) and its committed peers
/// (`committed_page`) made of the same index leaf (`base_page`), entry by entry
/// (bd-idxmg).
///
/// An entry holds its rowid, so two transactions that touch the same one
/// changed the same row. A UNIQUE index may hold no two entries with the same
/// key; those would be neighbours here. They cannot be on different leaves,
/// because the separator between the leaves would have that key as well.
///
/// The merge says nothing about the tree above the leaf: the caller must check
/// that the tree it commits leads to this leaf for the first and the last entry,
/// and so for all between them.
///
/// # Errors
///
/// The reason why the two cannot be merged.
pub fn merge_leaf_index_pages_safe(
    base_page: &[u8],
    committed_page: &[u8],
    txn_page: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
    order: &impl IndexLeafOrder,
    max_changed_entries: usize,
) -> Result<MergedIndexLeaf, IndexLeafMergeRefusal> {
    let parse =
        |page| parse_raw_index_cells(page, BTreePageType::LeafIndex, page_size, reserved_per_page);
    let (base, committed, txn) = (parse(base_page)?, parse(committed_page)?, parse(txn_page)?);
    // Most entries are the same bytes on all three pages.
    let compare = |lhs: &RawIndexCell<'_>, rhs: &RawIndexCell<'_>| {
        if lhs.entry == rhs.entry {
            Ordering::Equal
        } else {
            order.compare(lhs.entry, rhs.entry)
        }
    };

    let mut merged = Vec::with_capacity(committed.len().max(txn.len()) + 4);
    let mut changed_entries = 0usize;
    let (mut base, mut committed, mut txn) = (
        base.iter().peekable(),
        committed.iter().peekable(),
        txn.iter().peekable(),
    );
    loop {
        let heads = [base.peek(), committed.peek(), txn.peek()];
        let Some(least) = heads
            .into_iter()
            .flatten()
            .map(|cell| **cell)
            .min_by(&compare)
        else {
            break;
        };
        let is_least = |cell: &&RawIndexCell<'_>| compare(cell, &least).is_eq();
        let was = base.next_if(is_least);
        let theirs = committed.next_if(is_least);
        let ours = txn.next_if(is_least);

        let entry_was = was.map(|cell| cell.entry);
        let they_changed = entry_was != theirs.map(|cell| cell.entry);
        let we_changed = entry_was != ours.map(|cell| cell.entry);
        if they_changed && we_changed {
            return Err(IndexLeafMergeRefusal::Overlap);
        }
        if we_changed {
            changed_entries += 1;
            if changed_entries > max_changed_entries {
                return Err(IndexLeafMergeRefusal::IntentBudgetExceeded);
            }
        }
        if let Some(cell) = if we_changed { ours } else { theirs } {
            merged.push((cell, they_changed || we_changed));
        }
    }

    for pair in merged.windows(2) {
        let ((before, before_is_new), (after, after_is_new)) = (pair[0], pair[1]);
        if !before_is_new && !after_is_new {
            continue;
        }
        if !order.compare(before.entry, after.entry).is_lt() {
            return Err(IndexLeafMergeRefusal::UnsupportedLayout);
        }
        if order.same_unique_key(before.entry, after.entry) {
            return Err(IndexLeafMergeRefusal::DuplicateKey);
        }
    }
    let (Some((first, _)), Some((last, _))) = (merged.first(), merged.last()) else {
        return Err(IndexLeafMergeRefusal::TreeShape);
    };
    let cells: Vec<&[u8]> = merged.iter().map(|(cell, _)| cell.cell_bytes).collect();
    let page = repack_leaf_slices_canonical(
        BTreePageType::LeafIndex,
        &cells,
        page_size,
        reserved_per_page,
    )
    .map_err(|_| IndexLeafMergeRefusal::NoRoom)?;
    Ok(MergedIndexLeaf {
        page,
        changed_entries,
        first: first.entry.to_vec(),
        last: last.entry.to_vec(),
    })
}

/// Where an index interior page sends an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexRoute<'a> {
    pub child: PageNumber,
    /// The separators around that child, themselves entries of the index.
    pub before: Option<&'a [u8]>,
    pub after: Option<&'a [u8]>,
}

/// The way from the index interior page `page` to the leaf where `entry`
/// belongs. `None` when the page is no such page, one of its entries continues
/// on overflow pages, or it holds `entry` itself.
#[must_use]
pub fn index_interior_route<'a>(
    page: &'a [u8],
    entry: &[u8],
    page_size: PageSize,
    reserved_per_page: u8,
    order: &impl IndexLeafOrder,
) -> Option<IndexRoute<'a>> {
    let cells = parse_raw_index_cells(
        page,
        BTreePageType::InteriorIndex,
        page_size,
        reserved_per_page,
    )
    .ok()?;
    let slot = cells
        .binary_search_by(|cell| order.compare(cell.entry, entry))
        .err()?;
    let child = match cells.get(slot) {
        Some(cell) => cell.cell_bytes.first_chunk::<4>()?,
        None => page[8..12].first_chunk::<4>()?,
    };
    Some(IndexRoute {
        child: PageNumber::new(u32::from_be_bytes(*child))?,
        before: slot.checked_sub(1).map(|before| cells[before].entry),
        after: cells.get(slot).map(|cell| cell.entry),
    })
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use fsqlite_types::{
        BtreeRef, IntentFootprint, IntentOp, IntentOpKind, RowId, SemanticKeyKind, SemanticKeyRef,
        StructuralEffects, TableId,
    };

    /// Helper: build a minimal leaf table page with given rowid→payload pairs.
    fn build_leaf_table_page(rows: &[(i64, &[u8])], page_size: PageSize) -> Vec<u8> {
        let size = page_size.as_usize();
        let mut page = vec![0u8; size];
        let header_offset = 0;
        let usable = size;

        // Page type: LeafTable (0x0D)
        page[header_offset] = 13;

        let cell_count = rows.len();
        let cc = u16::try_from(cell_count).expect("cell count fits u16");
        let cc_bytes = cc.to_be_bytes();
        page[header_offset + 3] = cc_bytes[0];
        page[header_offset + 4] = cc_bytes[1];

        // Fragmented free = 0
        page[header_offset + 7] = 0;

        // Build cells from end of page
        let ptr_array_start = header_offset + 8; // leaf header = 8 bytes
        let mut write_offset = usable;

        // Sort rows by rowid for canonical ordering
        let mut sorted_rows: Vec<(i64, &[u8])> = rows.to_vec();
        sorted_rows.sort_by_key(|(k, _)| *k);

        for (i, (rowid, payload)) in sorted_rows.iter().enumerate() {
            // Encode cell: [varint payload_size][varint rowid][payload]
            let mut cell = Vec::with_capacity(20 + payload.len());
            let mut tmp = [0u8; 9];

            // payload_size varint
            let n1 = encode_varint(&mut tmp, payload.len() as u64);
            cell.extend_from_slice(&tmp[..n1]);

            // rowid varint
            #[allow(clippy::cast_sign_loss)]
            let n2 = encode_varint(&mut tmp, *rowid as u64);
            cell.extend_from_slice(&tmp[..n2]);

            // payload
            cell.extend_from_slice(payload);

            write_offset -= cell.len();
            page[write_offset..write_offset + cell.len()].copy_from_slice(&cell);

            // Write cell pointer
            #[allow(clippy::cast_possible_truncation)]
            let ptr = write_offset as u16;
            let ptr_bytes = ptr.to_be_bytes();
            let po = ptr_array_start + i * 2;
            page[po] = ptr_bytes[0];
            page[po + 1] = ptr_bytes[1];
        }

        // cell content start
        #[allow(clippy::cast_possible_truncation)]
        let content_start = write_offset as u16;
        let cs_be = content_start.to_be_bytes();
        page[header_offset + 5] = cs_be[0];
        page[header_offset + 6] = cs_be[1];

        page
    }

    /// Simple varint encoder for tests.
    #[allow(clippy::cast_possible_truncation)]
    fn encode_varint(buf: &mut [u8; 9], val: u64) -> usize {
        if val <= 0x7F {
            buf[0] = val as u8;
            return 1;
        }

        let mut v = val;
        let mut stack = [0u8; 9];

        // 9-byte varint: byte 9 stores full 8 bits
        let n = if v > 0x7FFF_FFFF_FFFF_FFFF {
            stack[0] = v as u8;
            v >>= 8;
            1
        } else {
            0
        };

        // Remaining bytes store 7 bits each
        let mut temp = [0u8; 8];
        let mut tn = 0;
        loop {
            temp[tn] = (v & 0x7F) as u8;
            v >>= 7;
            tn += 1;
            if v == 0 {
                break;
            }
        }

        // Write in reverse (big-endian-like)
        let total = n + tn;
        let mut wi = 0;
        for i in (0..tn).rev() {
            let byte = if wi < total - 1 {
                temp[i] | 0x80
            } else {
                temp[i]
            };
            buf[wi] = byte;
            wi += 1;
        }
        // Append the full-byte suffix if present
        if n > 0 {
            buf[wi] = stack[0];
            wi += 1;
        }
        wi
    }

    fn table_rowid_key_bytes(rowid: i64) -> Vec<u8> {
        let mut buf = [0u8; 10];
        let len = encode_table_rowid_key(rowid, &mut buf);
        buf[..len].to_vec()
    }

    fn table_id_1() -> TableId {
        TableId::new(1)
    }

    fn default_page_size() -> PageSize {
        PageSize::new(4096).expect("4096 is valid")
    }

    fn build_single_leaf_cell_page(page_type: u8, cell_offset: usize, cell: &[u8]) -> Vec<u8> {
        let mut page = vec![0u8; default_page_size().as_usize()];
        page[0] = page_type;
        page[3..5].copy_from_slice(&1_u16.to_be_bytes());
        page[5..7].copy_from_slice(
            &u16::try_from(cell_offset)
                .expect("test cell offset fits u16")
                .to_be_bytes(),
        );
        page[8..10].copy_from_slice(
            &u16::try_from(cell_offset)
                .expect("test cell pointer fits u16")
                .to_be_bytes(),
        );
        page[cell_offset..cell_offset + cell.len()].copy_from_slice(cell);
        page
    }

    fn build_single_interior_cell_page(page_type: u8, cell_offset: usize, cell: &[u8]) -> Vec<u8> {
        let mut page = vec![0u8; default_page_size().as_usize()];
        page[0] = page_type;
        page[3..5].copy_from_slice(&1_u16.to_be_bytes());
        page[5..7].copy_from_slice(
            &u16::try_from(cell_offset)
                .expect("test cell offset fits u16")
                .to_be_bytes(),
        );
        page[8..12].copy_from_slice(&1_u32.to_be_bytes());
        page[12..14].copy_from_slice(
            &u16::try_from(cell_offset)
                .expect("test cell pointer fits u16")
                .to_be_bytes(),
        );
        page[cell_offset..cell_offset + cell.len()].copy_from_slice(cell);
        page
    }

    // -----------------------------------------------------------------------
    // Test 1: Structured page merge parse→merge→repack round-trip
    // -----------------------------------------------------------------------
    #[test]
    fn test_parse_rejects_truncated_leaf_table_cell() {
        let ps = default_page_size();
        let tid = table_id_1();
        let page = build_single_leaf_cell_page(13, ps.as_usize() - 3, &[10, 1, 0xAA]);

        assert!(matches!(
            parse_btree_page(&page, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)),
            Err(MergeError::InvalidPageBuffer)
        ));
    }

    #[test]
    fn test_parse_rejects_truncated_leaf_index_cell() {
        let ps = default_page_size();
        let page = build_single_leaf_cell_page(10, ps.as_usize() - 2, &[10, 0xAA]);

        assert!(matches!(
            parse_btree_page(
                &page,
                ps,
                0,
                false,
                fsqlite_types::BtreeRef::Index(fsqlite_types::IndexId::new(1)),
            ),
            Err(MergeError::InvalidPageBuffer)
        ));
    }

    #[test]
    fn test_parse_rejects_truncated_interior_index_cell() {
        let ps = default_page_size();
        let page = build_single_interior_cell_page(2, ps.as_usize() - 6, &[0, 0, 0, 1, 10, 0xAA]);

        assert!(matches!(
            parse_btree_page(
                &page,
                ps,
                0,
                false,
                fsqlite_types::BtreeRef::Index(fsqlite_types::IndexId::new(1)),
            ),
            Err(MergeError::InvalidPageBuffer)
        ));
    }

    #[test]
    fn test_parse_rejects_truncated_interior_table_cell() {
        let ps = default_page_size();
        let tid = table_id_1();
        let page = build_single_interior_cell_page(5, ps.as_usize() - 5, &[0, 0, 0, 1, 0x81]);

        assert!(matches!(
            parse_btree_page(&page, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)),
            Err(MergeError::InvalidPageBuffer)
        ));
    }

    #[test]
    fn test_structured_page_merge_parse_merge_repack() {
        let ps = default_page_size();
        let tid = table_id_1();

        // Base page with rows 1, 2
        let base = build_leaf_table_page(&[(1, b"hello"), (2, b"world")], ps);

        // T1: adds row 3
        let t1 = build_leaf_table_page(&[(1, b"hello"), (2, b"world"), (3, b"foo")], ps);

        // T2: adds row 4
        let t2 = build_leaf_table_page(&[(1, b"hello"), (2, b"world"), (4, b"bar")], ps);

        let base_parsed =
            parse_btree_page(&base, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        let t1_parsed =
            parse_btree_page(&t1, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        let t2_parsed =
            parse_btree_page(&t2, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();

        assert_eq!(base_parsed.cells.len(), 2);
        assert_eq!(t1_parsed.cells.len(), 3);
        assert_eq!(t2_parsed.cells.len(), 3);

        // Diff
        let patch_t1 = diff_parsed_pages(&base_parsed, &t1_parsed).unwrap();
        let patch_t2 = diff_parsed_pages(&base_parsed, &t2_parsed).unwrap();

        assert_eq!(patch_t1.cell_ops.len(), 1); // insert row 3
        assert_eq!(patch_t2.cell_ops.len(), 1); // insert row 4

        // Merge
        let merged =
            merge_structured_patches(&patch_t1, &patch_t2, MergePageKind::BtreeLeafTable).unwrap();

        assert_eq!(merged.cell_ops.len(), 2);
        assert!(merged.raw_xor_ranges.is_empty());

        // Apply and repack
        let merged_cells = apply_patch(&base_parsed, &merged).unwrap();
        assert_eq!(merged_cells.len(), 4);

        let repacked =
            repack_btree_page(&merged_cells, BTreePageType::LeafTable, ps, 0, false, None).unwrap();

        // Verify round-trip: reparse and check
        let re_parsed =
            parse_btree_page(&repacked, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        assert_eq!(re_parsed.cells.len(), 4);

        // Verify idempotence: repack(parse(repacked)) == repacked
        let re_repacked = repack_btree_page(
            &re_parsed.cells,
            BTreePageType::LeafTable,
            ps,
            0,
            false,
            None,
        )
        .unwrap();
        assert_eq!(
            repacked, re_repacked,
            "canonical repacker must be idempotent"
        );
    }

    // -----------------------------------------------------------------------
    // Test 2: Raw XOR forbidden for structured pages
    // -----------------------------------------------------------------------
    #[test]
    fn test_raw_xor_forbidden_for_structured_pages() {
        let patch_with_xor = StructuredPagePatch {
            header_ops: Vec::new(),
            cell_ops: Vec::new(),
            free_ops: Vec::new(),
            raw_xor_ranges: vec![RangeXorPatch {
                offset: 100,
                data: vec![0xFF; 10],
            }],
        };

        let empty = StructuredPagePatch::default();

        // Structured pages MUST reject raw XOR
        for kind in [
            MergePageKind::BtreeLeafTable,
            MergePageKind::BtreeLeafIndex,
            MergePageKind::BtreeInteriorTable,
            MergePageKind::BtreeInteriorIndex,
            MergePageKind::Overflow,
            MergePageKind::Freelist,
            MergePageKind::PointerMap,
        ] {
            let result = merge_structured_patches(&patch_with_xor, &empty, kind);
            assert_eq!(
                result.unwrap_err(),
                MergeError::RawXorForbiddenForStructuredPage,
                "raw XOR must be forbidden for {kind:?}"
            );
        }

        // Opaque pages may use raw XOR
        let result = merge_structured_patches(&patch_with_xor, &empty, MergePageKind::Opaque);
        assert!(result.is_ok(), "opaque pages should allow raw XOR");

        // Validate via StructuredPagePatch method too
        assert!(
            patch_with_xor
                .validate_no_raw_xor_for_structured(MergePageKind::BtreeLeafTable)
                .is_err()
        );
        assert!(
            patch_with_xor
                .validate_no_raw_xor_for_structured(MergePageKind::Opaque)
                .is_ok()
        );
    }

    // -----------------------------------------------------------------------
    // Test 3: Merge ladder level 1 — no conflict, direct commit
    // -----------------------------------------------------------------------
    #[test]
    fn test_merge_ladder_level1_no_conflict_direct_commit() {
        let ps = default_page_size();
        let base = build_leaf_table_page(&[(1, b"hello")], ps);
        let txn = build_leaf_table_page(&[(1, b"hello"), (2, b"world")], ps);

        // Base unchanged (committed == base) → Level 1: no merge needed
        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base, // base_page
            &base, // committed_page (unchanged)
            &txn,  // txn_page
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(table_id_1()),
            1, // snapshot epoch
            1, // current epoch (same)
            None,
            None,
            None,
        )
        .unwrap();

        assert_eq!(result, MergeLadderResult::NoConflict);
    }

    // -----------------------------------------------------------------------
    // Test 4: Merge ladder level 2 — deterministic rebase
    // -----------------------------------------------------------------------
    #[test]
    #[allow(clippy::items_after_statements)]
    fn test_merge_ladder_level2_deterministic_rebase() {
        let ps = default_page_size();
        let tid = table_id_1();

        let base = build_leaf_table_page(&[(1, b"aaa")], ps);
        let committed = build_leaf_table_page(&[(1, b"aaa"), (5, b"ccc")], ps);
        let txn = build_leaf_table_page(&[(1, b"aaa"), (10, b"ddd")], ps);

        // Intent log with disjoint rowid inserts, no blocking reads
        let intent_log = vec![IntentOp {
            schema_epoch: 1,
            footprint: IntentFootprint {
                reads: Vec::new(),
                writes: vec![SemanticKeyRef::new(
                    BtreeRef::Table(tid),
                    SemanticKeyKind::TableRow,
                    table_rowid_key_bytes(10).as_slice(),
                )],
                structural: StructuralEffects::NONE,
            },
            op: IntentOpKind::Insert {
                table: tid,
                key: RowId::new(10),
                record: b"ddd".to_vec(),
            },
        }];

        // No base row reader needed for Insert ops (they don't replay expressions)
        // But the rebase engine needs it — we provide a simple one
        struct SimpleReader;
        impl BaseRowReader for SimpleReader {
            fn read_base_row(&self, _table: TableId, _key: RowId) -> Option<Vec<u8>> {
                None // Row 10 doesn't exist in committed base
            }
        }

        struct NoSchema;
        impl RebaseSchemaLookup for NoSchema {
            fn table_constraints(
                &self,
                _table: TableId,
            ) -> Option<crate::deterministic_rebase::TableConstraints> {
                None
            }
            fn table_indexes(&self, _table: TableId) -> Vec<crate::index_regen::IndexDef> {
                Vec::new()
            }
        }

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            Some(&intent_log),
            Some(&SimpleReader),
            Some(&NoSchema),
        )
        .unwrap();

        // Insert ops with no blocking reads pass eligibility but rebase of
        // Insert ops may fail (target row not found is expected for inserts
        // in the current rebase engine). The ladder will fall through to
        // Level 3 (structured patch merge) which should succeed since the
        // rows are on disjoint rowids.
        match result {
            MergeLadderResult::RebaseSucceeded { .. }
            | MergeLadderResult::StructuredMergeSucceeded { .. } => {
                // Either path is valid — rebase may succeed or fall through to merge
            }
            other => assert!(
                matches!(
                    &other,
                    MergeLadderResult::RebaseSucceeded { .. }
                        | MergeLadderResult::StructuredMergeSucceeded { .. }
                ),
                "expected rebase or structured merge, got {other:?}"
            ),
        }
    }

    // -----------------------------------------------------------------------
    // Test 5: Merge ladder level 3 — cell-disjoint physical merge
    // -----------------------------------------------------------------------
    #[test]
    fn test_merge_ladder_level3_cell_disjoint_physical_merge() {
        let ps = default_page_size();
        let tid = table_id_1();

        let base = build_leaf_table_page(&[(1, b"orig"), (2, b"orig2")], ps);
        // T1: modified row 1
        let committed = build_leaf_table_page(&[(1, b"from_t1"), (2, b"orig2")], ps);
        // T2: also modified row 2
        let txn = build_leaf_table_page(&[(1, b"orig"), (2, b"from_t2")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            None, // No intent log — skip rebase, go to structured merge
            None,
            None,
        )
        .unwrap();

        match result {
            MergeLadderResult::StructuredMergeSucceeded { merged_page } => {
                let parsed = parse_btree_page(
                    &merged_page,
                    ps,
                    0,
                    false,
                    fsqlite_types::BtreeRef::Table(tid),
                )
                .unwrap();
                assert_eq!(parsed.cells.len(), 2, "merged page should have 2 cells");
                // Verify all rowids present
                let rowids: Vec<i64> = parsed.cells.iter().filter_map(|c| c.rowid).collect();
                assert!(rowids.contains(&1));
                assert!(rowids.contains(&2));
            }
            other => assert!(
                matches!(&other, MergeLadderResult::StructuredMergeSucceeded { .. }),
                "expected StructuredMergeSucceeded, got {other:?}"
            ),
        }
    }

    // -----------------------------------------------------------------------
    // Test 6: Merge ladder level 4 — cell overlap → `SQLITE_BUSY_SNAPSHOT`
    // -----------------------------------------------------------------------
    #[test]
    fn test_merge_ladder_level4_cell_overlap_abort() {
        let ps = default_page_size();
        let tid = table_id_1();

        let base = build_leaf_table_page(&[(1, b"orig")], ps);
        // T1: modified row 1
        let committed = build_leaf_table_page(&[(1, b"from_t1")], ps);
        // T2: also modified row 1
        let txn = build_leaf_table_page(&[(1, b"from_t2")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            None,
            None,
            None,
        )
        .unwrap();

        assert_eq!(
            result,
            MergeLadderResult::AbortBusySnapshot,
            "overlapping cell modifications must abort"
        );
    }

    // -----------------------------------------------------------------------
    // Test 7: Cell key digest alignment with SemanticKeyRef
    // -----------------------------------------------------------------------
    #[test]
    fn test_cell_key_digest_alignment_with_semantic_key_ref() {
        let ps = default_page_size();
        let tid = table_id_1();
        let rowid: i64 = 42;

        let page = build_leaf_table_page(&[(rowid, b"test_payload")], ps);
        let parsed =
            parse_btree_page(&page, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();

        assert_eq!(parsed.cells.len(), 1);

        // Compute the expected digest using SemanticKeyRef::compute_digest
        let expected_digest = SemanticKeyRef::compute_digest(
            SemanticKeyKind::TableRow,
            BtreeRef::Table(tid),
            table_rowid_key_bytes(rowid).as_slice(),
        );

        assert_eq!(
            parsed.cells[0].cell_key_digest, expected_digest,
            "parsed cell digest must match SemanticKeyRef::compute_digest"
        );

        // Also verify via SemanticKeyRef::new
        let skr = SemanticKeyRef::new(
            BtreeRef::Table(tid),
            SemanticKeyKind::TableRow,
            table_rowid_key_bytes(rowid).as_slice(),
        );
        assert_eq!(
            parsed.cells[0].cell_key_digest, skr.key_digest,
            "parsed cell digest must match SemanticKeyRef.key_digest"
        );

        let cell_key = crate::cell_visibility::CellKey::table_row(BtreeRef::Table(tid), rowid);
        assert_eq!(
            parsed.cells[0].cell_key_digest, cell_key.key_digest,
            "physical merge must use the same table-row digest as CellKey::table_row"
        );
    }

    #[test]
    fn test_negative_cell_key_digest_alignment_with_cell_key_table_row() {
        let ps = default_page_size();
        let tid = table_id_1();
        let rowid: i64 = -42;

        let page = build_leaf_table_page(&[(rowid, b"negative")], ps);
        let parsed =
            parse_btree_page(&page, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        let cell_key = crate::cell_visibility::CellKey::table_row(BtreeRef::Table(tid), rowid);

        assert_eq!(parsed.cells.len(), 1);
        assert_eq!(
            parsed.cells[0].cell_key_digest, cell_key.key_digest,
            "negative rowid digests must stay canonical across merge and cell MVCC"
        );
    }

    // -----------------------------------------------------------------------
    // Test 8: Merged state equivalent to serial execution (proptest)
    // -----------------------------------------------------------------------
    #[test]
    fn test_merged_state_equivalent_to_serial_execution() {
        // Verify that physical merge produces output equivalent to some serial
        // execution of the participating transactions.
        //
        // For disjoint-rowid inserts: serial(T1, T2) and serial(T2, T1) both
        // produce the same result, which merge must match.
        let ps = default_page_size();
        let tid = table_id_1();

        let base = build_leaf_table_page(&[(1, b"base")], ps);

        // T1: insert row 10
        let t1 = build_leaf_table_page(&[(1, b"base"), (10, b"t1_data")], ps);
        // T2: insert row 20
        let t2 = build_leaf_table_page(&[(1, b"base"), (20, b"t2_data")], ps);

        // Serial execution: apply T1, then T2
        let serial_result =
            build_leaf_table_page(&[(1, b"base"), (10, b"t1_data"), (20, b"t2_data")], ps);

        // Physical merge
        let base_parsed =
            parse_btree_page(&base, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        let t1_parsed =
            parse_btree_page(&t1, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();
        let t2_parsed =
            parse_btree_page(&t2, ps, 0, false, fsqlite_types::BtreeRef::Table(tid)).unwrap();

        let patch_t1 = diff_parsed_pages(&base_parsed, &t1_parsed).unwrap();
        let patch_t2 = diff_parsed_pages(&base_parsed, &t2_parsed).unwrap();

        let merged_patch =
            merge_structured_patches(&patch_t1, &patch_t2, MergePageKind::BtreeLeafTable).unwrap();

        let merged_cells = apply_patch(&base_parsed, &merged_patch).unwrap();
        let merged_page =
            repack_btree_page(&merged_cells, BTreePageType::LeafTable, ps, 0, false, None).unwrap();

        // Parse both and compare semantic content (rowids + payloads)
        let merged_parsed = parse_btree_page(
            &merged_page,
            ps,
            0,
            false,
            fsqlite_types::BtreeRef::Table(tid),
        )
        .unwrap();
        let serial_parsed = parse_btree_page(
            &serial_result,
            ps,
            0,
            false,
            fsqlite_types::BtreeRef::Table(tid),
        )
        .unwrap();

        assert_eq!(merged_parsed.cells.len(), serial_parsed.cells.len());

        for (mc, sc) in merged_parsed.cells.iter().zip(serial_parsed.cells.iter()) {
            assert_eq!(mc.rowid, sc.rowid, "rowids must match serial execution");
            assert_eq!(
                mc.cell_key_digest, sc.cell_key_digest,
                "digests must match serial execution"
            );
            assert_eq!(
                mc.cell_bytes, sc.cell_bytes,
                "cell bytes must match serial execution"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Additional edge-case tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_repack_empty_page() {
        let ps = default_page_size();
        let tid = table_id_1();
        let repacked =
            repack_btree_page(&[], BTreePageType::LeafTable, ps, 0, false, None).unwrap();
        let _parsed = parse_btree_page(&repacked, ps, 0, false, BtreeRef::Table(tid)).unwrap();
    }

    #[test]
    fn test_empty_patch_merge() {
        let a = StructuredPagePatch::default();
        let b = StructuredPagePatch::default();
        let result = merge_structured_patches(&a, &b, MergePageKind::BtreeLeafTable).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_schema_epoch_mismatch_aborts_ladder() {
        let ps = default_page_size();
        let base = build_leaf_table_page(&[(1, b"a")], ps);
        let committed = build_leaf_table_page(&[(1, b"a"), (2, b"b")], ps);
        let txn = build_leaf_table_page(&[(1, b"a"), (3, b"c")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(table_id_1()),
            1, // snapshot epoch
            2, // current epoch (different!)
            None,
            None,
            None,
        );

        match result {
            Err(MergeError::SchemaEpochMismatch {
                expected: 1,
                actual: 2,
            }) => {}
            other => assert!(
                matches!(
                    &other,
                    Err(MergeError::SchemaEpochMismatch {
                        expected: 1,
                        actual: 2
                    })
                ),
                "expected SchemaEpochMismatch, got {other:?}"
            ),
        }
    }

    #[test]
    fn test_policy_off_always_aborts() {
        let ps = default_page_size();
        let base = build_leaf_table_page(&[(1, b"a")], ps);
        let committed = build_leaf_table_page(&[(1, b"a"), (2, b"b")], ps);
        let txn = build_leaf_table_page(&[(1, b"a"), (3, b"c")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Off,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(table_id_1()),
            1,
            1,
            None,
            None,
            None,
        )
        .unwrap();

        assert_eq!(result, MergeLadderResult::AbortBusySnapshot);
    }

    #[test]
    fn test_delete_merge_disjoint() {
        let ps = default_page_size();
        let tid = table_id_1();

        let base = build_leaf_table_page(&[(1, b"a"), (2, b"b"), (3, b"c")], ps);
        // T1: delete row 1
        let t1 = build_leaf_table_page(&[(2, b"b"), (3, b"c")], ps);
        // T2: delete row 3
        let t2 = build_leaf_table_page(&[(1, b"a"), (2, b"b")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &t1,
            &t2,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            None,
            None,
            None,
        )
        .unwrap();

        match result {
            MergeLadderResult::StructuredMergeSucceeded { merged_page } => {
                let parsed = parse_btree_page(
                    &merged_page,
                    ps,
                    0,
                    false,
                    fsqlite_types::BtreeRef::Table(tid),
                )
                .unwrap();
                assert_eq!(parsed.cells.len(), 1);
                assert_eq!(parsed.cells[0].rowid, Some(2));
            }
            other => assert!(
                matches!(&other, MergeLadderResult::StructuredMergeSucceeded { .. }),
                "expected StructuredMergeSucceeded, got {other:?}"
            ),
        }
    }

    // -----------------------------------------------------------------------
    // E2E Test: Merge ladder with concurrent writers (bd-3dv4)
    // -----------------------------------------------------------------------

    /// Simulate two concurrent writers inserting disjoint rowids on the same
    /// leaf page, then verify the merge ladder produces the correct outcome.
    /// Also covers the conflicting case (same rowid → abort).
    ///
    /// This exercises the full pipeline:
    ///   base snapshot → writer T1 commits → writer T2 attempts commit
    ///   → merge ladder evaluates → result matches serial schedule.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_e2e_merge_ladder_concurrent_writers() {
        let ps = default_page_size();
        let tid = table_id_1();

        // ---- CASE 1: Commuting writes (disjoint rowids) ----
        //
        // Base state: {row 1 = "init"}
        // Writer T1 (commits first): inserts row 5 → committed = {1, 5}
        // Writer T2 (attempts commit): inserts row 10 → tentative = {1, 10}
        //
        // Serial schedule equivalent: T1 then T2 → {1, 5, 10}
        let base = build_leaf_table_page(&[(1, b"init")], ps);
        let t1_committed = build_leaf_table_page(&[(1, b"init"), (5, b"t1val")], ps);
        let t2_tentative = build_leaf_table_page(&[(1, b"init"), (10, b"t2val")], ps);

        let result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &t1_committed,
            &t2_tentative,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1, // snapshot epoch
            1, // current epoch (same)
            None,
            None,
            None,
        )
        .expect("disjoint merge should succeed");

        match result {
            MergeLadderResult::StructuredMergeSucceeded { ref merged_page } => {
                let parsed = parse_btree_page(
                    merged_page,
                    ps,
                    0,
                    false,
                    fsqlite_types::BtreeRef::Table(tid),
                )
                .unwrap();
                assert_eq!(
                    parsed.cells.len(),
                    3,
                    "bead_id=bd-3dv4 case=e2e_commuting expected 3 rows after merge"
                );
                let rowids: Vec<i64> = parsed.cells.iter().filter_map(|c| c.rowid).collect();
                assert!(
                    rowids.contains(&1),
                    "bead_id=bd-3dv4 case=e2e_commuting missing row 1"
                );
                assert!(
                    rowids.contains(&5),
                    "bead_id=bd-3dv4 case=e2e_commuting missing row 5"
                );
                assert!(
                    rowids.contains(&10),
                    "bead_id=bd-3dv4 case=e2e_commuting missing row 10"
                );

                // Verify result matches serial schedule (T1 then T2).
                let serial =
                    build_leaf_table_page(&[(1, b"init"), (5, b"t1val"), (10, b"t2val")], ps);
                let serial_parsed =
                    parse_btree_page(&serial, ps, 0, false, fsqlite_types::BtreeRef::Table(tid))
                        .unwrap();

                // Same number of cells
                assert_eq!(parsed.cells.len(), serial_parsed.cells.len());

                // Same rowids
                let serial_rowids: Vec<i64> =
                    serial_parsed.cells.iter().filter_map(|c| c.rowid).collect();
                assert_eq!(rowids, serial_rowids);

                // Same cell data (key digests and bytes)
                for (merged_cell, serial_cell) in
                    parsed.cells.iter().zip(serial_parsed.cells.iter())
                {
                    assert_eq!(
                        merged_cell.cell_key_digest, serial_cell.cell_key_digest,
                        "bead_id=bd-3dv4 case=e2e_commuting digest mismatch"
                    );
                    assert_eq!(
                        merged_cell.cell_bytes, serial_cell.cell_bytes,
                        "bead_id=bd-3dv4 case=e2e_commuting cell bytes mismatch for rowid {:?}",
                        merged_cell.rowid
                    );
                }
            }
            other => assert!(
                matches!(&other, MergeLadderResult::StructuredMergeSucceeded { .. }),
                "bead_id=bd-3dv4 case=e2e_commuting expected StructuredMergeSucceeded, got {other:?}"
            ),
        }

        // ---- CASE 2: Non-commuting writes (same rowid → abort) ----
        //
        // Base state: {row 1 = "init"}
        // Writer T1 (commits first): modifies row 1 → {row 1 = "t1mod"}
        // Writer T2 (attempts commit): modifies row 1 → {row 1 = "t2mod"}
        //
        // Same cell modified by both → SQLITE_BUSY_SNAPSHOT
        let t1_conflict = build_leaf_table_page(&[(1, b"t1mod")], ps);
        let t2_conflict = build_leaf_table_page(&[(1, b"t2mod")], ps);

        let conflict_result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &t1_conflict,
            &t2_conflict,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            None,
            None,
            None,
        )
        .expect("conflict should return AbortBusySnapshot, not error");

        assert_eq!(
            conflict_result,
            MergeLadderResult::AbortBusySnapshot,
            "bead_id=bd-3dv4 case=e2e_conflict expected abort for same-rowid conflict"
        );

        // ---- CASE 3: Multiple disjoint writers on same page ----
        //
        // Base state: {row 1 = "base"}
        // T1 inserts rows 2 and 3 (keeps row 1 unchanged)
        // T2 inserts rows 100 and 200 (keeps row 1 unchanged)
        // Expected: all 5 rows present after merge
        let base_multi = build_leaf_table_page(&[(1, b"base")], ps);
        let t1_multi = build_leaf_table_page(&[(1, b"base"), (2, b"t1a"), (3, b"t1b")], ps);
        let t2_multi = build_leaf_table_page(&[(1, b"base"), (100, b"t2a"), (200, b"t2b")], ps);

        let multi_result = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base_multi,
            &t1_multi,
            &t2_multi,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            fsqlite_types::BtreeRef::Table(tid),
            1,
            1,
            None,
            None,
            None,
        )
        .expect("multi-insert disjoint merge should succeed");

        match multi_result {
            MergeLadderResult::StructuredMergeSucceeded { ref merged_page } => {
                let parsed = parse_btree_page(
                    merged_page,
                    ps,
                    0,
                    false,
                    fsqlite_types::BtreeRef::Table(tid),
                )
                .unwrap();
                assert_eq!(
                    parsed.cells.len(),
                    5,
                    "bead_id=bd-3dv4 case=e2e_multi expected 5 rows"
                );
                let rowids: Vec<i64> = parsed.cells.iter().filter_map(|c| c.rowid).collect();
                for expected in &[1, 2, 3, 100, 200] {
                    assert!(
                        rowids.contains(expected),
                        "bead_id=bd-3dv4 case=e2e_multi missing row {expected}"
                    );
                }

                // Compare against serial schedule
                let serial = build_leaf_table_page(
                    &[
                        (1, b"base"),
                        (2, b"t1a"),
                        (3, b"t1b"),
                        (100, b"t2a"),
                        (200, b"t2b"),
                    ],
                    ps,
                );
                let serial_parsed =
                    parse_btree_page(&serial, ps, 0, false, fsqlite_types::BtreeRef::Table(tid))
                        .unwrap();
                assert_eq!(parsed.cells.len(), serial_parsed.cells.len());
                for (mc, sc) in parsed.cells.iter().zip(serial_parsed.cells.iter()) {
                    assert_eq!(mc.cell_key_digest, sc.cell_key_digest);
                    assert_eq!(mc.cell_bytes, sc.cell_bytes);
                }
            }
            other => assert!(
                matches!(&other, MergeLadderResult::StructuredMergeSucceeded { .. }),
                "bead_id=bd-3dv4 case=e2e_multi expected StructuredMergeSucceeded, got {other:?}"
            ),
        }
    }

    #[test]
    fn test_fast_leaf_table_merge_matches_evaluate_merge_ladder_byte_for_byte() {
        let ps = PageSize::DEFAULT;
        let tid = TableId::new(9);
        let btree_ref = BtreeRef::Table(tid);

        let base = build_leaf_table_page(&[(1, b"a"), (5, b"b"), (10, b"c"), (20, b"d")], ps);
        // Committed updates row 5, deletes row 10, inserts row 15.
        let committed = build_leaf_table_page(&[(1, b"a"), (5, b"b2"), (15, b"e"), (20, b"d")], ps);
        // Txn inserts row 2, updates row 20, inserts row 30.
        let txn = build_leaf_table_page(
            &[
                (1, b"a"),
                (2, b"x"),
                (5, b"b"),
                (10, b"c"),
                (20, b"d2"),
                (30, b"z"),
            ],
            ps,
        );

        let reference = evaluate_merge_ladder(
            WriteMergePolicy::Safe,
            &base,
            &committed,
            &txn,
            ps,
            0,
            false,
            MergePageKind::BtreeLeafTable,
            btree_ref,
            1,
            1,
            None,
            None,
            None,
        )
        .expect("reference merge");
        let MergeLadderResult::StructuredMergeSucceeded {
            merged_page: ref_bytes,
        } = reference
        else {
            panic!("expected reference structured merge");
        };

        let fast = merge_leaf_table_pages_safe(&base, &committed, &txn, ps, 0, btree_ref, 16)
            .expect("fast merge");
        let LeafTableFastMergeOutcome::Merged {
            merged_page: fast_bytes,
            txn_changed_rowids,
        } = fast
        else {
            panic!("expected fast merged outcome, got {fast:?}");
        };
        assert_eq!(
            fast_bytes, ref_bytes,
            "fast merge must be byte-identical to evaluate_merge_ladder"
        );
        assert_eq!(txn_changed_rowids, vec![2, 20, 30]);

        let diff_only = diff_leaf_table_changed_rowids_no_overflow(&base, &txn, ps, 0)
            .expect("diff ok")
            .expect("valid leaf diff");
        assert_eq!(diff_only, vec![2, 20, 30]);

        // Intent budget enforcement
        let budget_exceeded =
            merge_leaf_table_pages_safe(&base, &committed, &txn, ps, 0, btree_ref, 2)
                .expect("budget check");
        assert_eq!(
            budget_exceeded,
            LeafTableFastMergeOutcome::IntentBudgetExceeded
        );

        // Cell overlap must fail closed with CellOverlap and matching digest
        let overlap_txn =
            build_leaf_table_page(&[(1, b"a"), (5, b"b_conflict"), (10, b"c"), (20, b"d")], ps);
        let overlap_err =
            merge_leaf_table_pages_safe(&base, &committed, &overlap_txn, ps, 0, btree_ref, 16)
                .expect_err("overlap must return CellOverlap");
        assert_eq!(
            overlap_err,
            MergeError::CellOverlap {
                cell_key_digest: table_rowid_digest(btree_ref, 5)
            }
        );

        // NoConflict when base == committed
        let no_conflict = merge_leaf_table_pages_safe(&base, &base, &txn, ps, 0, btree_ref, 16)
            .expect("no conflict");
        assert_eq!(
            no_conflict,
            LeafTableFastMergeOutcome::NoConflict {
                txn_changed_rowids: vec![2, 20, 30]
            }
        );
    }

    /// A leaf whose cells stay where they are while others change, as on a page
    /// that a B-tree keeps.
    #[derive(Clone)]
    struct LeafInPlace {
        page: Vec<u8>,
        /// For each rowid the offset of its cell and its payload.
        rows: BTreeMap<i64, (usize, Vec<u8>)>,
        /// The lowest offset a cell ever had.
        content_start: usize,
    }

    impl LeafInPlace {
        fn new(page_size: PageSize) -> Self {
            let mut page = vec![0; page_size.as_usize()];
            page[0] = 0x0D;
            Self {
                content_start: page.len(),
                page,
                rows: BTreeMap::new(),
            }
        }

        fn cell(rowid: i64, payload: &[u8]) -> Vec<u8> {
            let mut varint = [0; 9];
            let len = encode_varint(&mut varint, payload.len() as u64);
            let mut cell = varint[..len].to_vec();
            let len = encode_varint(&mut varint, rowid.cast_unsigned());
            cell.extend_from_slice(&varint[..len]);
            cell.extend_from_slice(payload);
            cell
        }

        /// Write a row's cell at `offset`, or below all others if there is room.
        fn put(&mut self, offset: Option<usize>, rowid: i64, payload: &[u8]) {
            let cell = Self::cell(rowid, payload);
            let at = offset.unwrap_or_else(|| self.content_start.saturating_sub(cell.len()));
            if at < 8 + 2 * (self.rows.len() + 1) {
                return;
            }
            self.content_start = self.content_start.min(at);
            self.page[at..at + cell.len()].copy_from_slice(&cell);
            self.rows.insert(rowid, (at, payload.to_vec()));
            self.point_to_cells();
        }

        /// Remove a row. Its cell becomes a free block.
        fn remove(&mut self, rowid: i64) {
            let (at, _) = self.rows.remove(&rowid).expect("a row of the leaf");
            self.page[at..at + 4].copy_from_slice(&[0, 0, 0, 9]);
            self.point_to_cells();
        }

        /// Remove a row and move the cells below its own up to close the gap.
        fn remove_and_close_gap(&mut self, rowid: i64) {
            let (gap, payload) = self.rows.remove(&rowid).expect("a row of the leaf");
            let size = Self::cell(rowid, &payload).len();
            let start = self.content_start;
            self.page.copy_within(start..gap, start + size);
            self.content_start += size;
            for (at, _) in self.rows.values_mut().filter(|(at, _)| *at < gap) {
                *at += size;
            }
            self.point_to_cells();
        }

        fn point_to_cells(&mut self) {
            let be_bytes = |n: usize| u16::try_from(n).expect("within a page").to_be_bytes();
            self.page[3..5].copy_from_slice(&be_bytes(self.rows.len()));
            for (i, (at, _)) in self.rows.values().enumerate() {
                self.page[8 + 2 * i..10 + 2 * i].copy_from_slice(&be_bytes(*at));
            }
        }
    }

    /// The rows a page comparison names are the rows that were changed, and it
    /// looks at few others.
    #[test]
    fn a_leaf_comparison_names_the_changed_rows() {
        fn compare(base: &[u8], txn: &[u8]) -> Result<Option<Vec<i64>>, MergeError> {
            let page_size = PageSize::new(u32::try_from(base.len()).unwrap()).unwrap();
            diff_leaf_table_changed_rowids_no_overflow(base, txn, page_size, 0)
        }
        /// The cells both leaves hold, and how many of them a comparison parses.
        fn cells_and_looked_at(base: &[u8], txn: &[u8]) -> (usize, usize) {
            let page_size = PageSize::new(u32::try_from(base.len()).unwrap()).unwrap();
            let pointers = |page| raw_leaf_table_cell_pointers(page, page_size, 0);
            let of_base = pointers(base).unwrap().unwrap();
            let of_txn = pointers(txn).unwrap().unwrap();
            let (in_base, in_txn) = cells_that_may_differ(base, of_base, txn, of_txn);
            let looked_at = in_base.iter().chain(&in_txn).map(ExactSizeIterator::len);
            (of_base.len() + of_txn.len(), looked_at.sum())
        }

        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut below = |bound: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            usize::try_from(state % bound as u64).expect("below a usize bound")
        };
        let (mut cells, mut looked_at) = (0, 0);
        for case in 0..3_000 {
            let page_size = PageSize::new([512, 4096, 65_536][case % 3]).unwrap();
            // In some leaves all rows have one size.
            let one_size = (case % 5 == 0).then(|| 3 + below(48));
            let new_row = |below: &mut dyn FnMut(usize) -> usize| {
                let size = one_size.unwrap_or_else(|| 3 + below(48));
                let payload = (0..size).map(|_| below(256).to_le_bytes()[0]);
                let payload: Vec<u8> = payload.collect();
                (i64::try_from(below(400)).unwrap() - 100, payload)
            };
            // Half of the leaves were filled in the order of their rowids.
            let in_order = case % 2 == 0;
            let mut rows: Vec<_> = (0..below(90)).map(|_| new_row(&mut below)).collect();
            if in_order {
                rows.sort_by_key(|row| row.0);
            }
            let mut base = LeafInPlace::new(page_size);
            for (rowid, payload) in rows {
                base.put(None, rowid, &payload);
            }

            // One change, a few, or many.
            let mut txn = base.clone();
            let changes = [1, 1, 3, 60][below(4)];
            for _ in 0..changes {
                let (rowid, payload) = new_row(&mut below);
                let nth = below(txn.rows.len() + 1);
                let row = txn.rows.iter().nth(nth);
                let row = row.map(|(id, (at, payload))| (*id, *at, payload.clone()));
                match (below(5), row) {
                    (4, Some((id, ..))) => txn.remove_and_close_gap(id),
                    (0, Some((id, at, mut old))) => {
                        let byte = below(old.len());
                        old[byte] ^= 1;
                        txn.put(Some(at), id, &old);
                    }
                    (1, Some((id, ..))) => txn.remove(id),
                    // Another row in the space of this one.
                    (2, Some((id, at, old)))
                        if old.len() > 3 && !txn.rows.contains_key(&(id + 1)) =>
                    {
                        txn.remove(id);
                        txn.put(Some(at), id + 1, &old[1..]);
                    }
                    _ => txn.put(None, rowid, &payload),
                }
            }

            let payload_in = |leaf: &LeafInPlace, id| leaf.rows.get(&id).map(|row| row.1.clone());
            let mut expected: Vec<i64> = base.rows.keys().chain(txn.rows.keys()).copied().collect();
            expected.sort_unstable();
            expected.dedup();
            expected.retain(|&id| payload_in(&base, id) != payload_in(&txn, id));
            assert_eq!(
                compare(&base.page, &txn.page).expect("valid pages"),
                Some(expected),
                "case {case}, {changes} changes"
            );

            if changes == 1 && in_order && page_size.get() >= 4096 {
                let (held, looked) = cells_and_looked_at(&base.page, &txn.page);
                cells += held;
                looked_at += looked;
            }
        }
        assert!(looked_at * 8 < cells, "{looked_at} of {cells} cells");

        // A removal in a full leaf that closes its gap moves the cells behind it,
        // and an update of a row that grows does so before it writes the row. If
        // the rows have one size, the cell pointers do not tell which one it was.
        for (rows, size) in [(100, 30), (290, 5)] {
            let mut full = LeafInPlace::new(PageSize::new(4096).unwrap());
            for rowid in 1..=rows {
                full.put(None, rowid, &[7; 31][..size]);
            }
            for rowid in 1..=rows {
                let mut without = full.clone();
                without.remove_and_close_gap(rowid);
                let mut grown = without.clone();
                grown.put(None, rowid, &[7; 31][..=size]);
                for other in [without, grown] {
                    assert_eq!(compare(&full.page, &other.page), Ok(Some(vec![rowid])));
                    let (_, looked) = cells_and_looked_at(&full.page, &other.page);
                    assert!(looked <= 6, "{looked} cells looked at for row {rowid}");
                }
            }
            let mut without = full.clone();
            for rowid in 50..53 {
                without.remove_and_close_gap(rowid);
            }
            assert_eq!(
                compare(&full.page, &without.page),
                Ok(Some(vec![50, 51, 52]))
            );
            let (_, looked) = cells_and_looked_at(&full.page, &without.page);
            assert!(looked <= 7, "{looked} cells looked at for three rows");
        }

        let mut leaf = LeafInPlace::new(PageSize::new(4096).unwrap());
        leaf.put(None, 5, b"row");
        // Bytes that belong to no cell name no row.
        let mut litter = leaf.page.clone();
        litter[100] = 1;
        assert_eq!(compare(&leaf.page, &litter), Ok(Some(vec![])));
        // A cell that starts among the cell pointers, and a page of another kind.
        let mut astray = leaf.page.clone();
        astray[8..10].copy_from_slice(&[0, 9]);
        assert!(compare(&leaf.page, &astray).is_err());
        let mut interior = leaf.page.clone();
        interior[0] = 0x05;
        assert_eq!(compare(&leaf.page, &interior), Ok(None));

        // A cell with an overflow chain names no row: the chain may differ too.
        let mut chained = LeafInPlace::new(PageSize::new(4096).unwrap()).page;
        chained[4] = 1;
        chained[8..10].copy_from_slice(&1000_u16.to_be_bytes());
        // 8,192 bytes of payload, row 5; 489 of them are on this page.
        chained[1000..1003].copy_from_slice(&[0xC0, 0x00, 5]);
        let mut other = chained.clone();
        other[1010] = 1;
        assert_eq!(compare(&chained, &other), Ok(None));
        other[1010] = 0;
        other[1500] = 1;
        assert_eq!(compare(&chained, &other), Ok(Some(vec![])));
    }

    #[test]
    fn a_leaf_merge_refuses_what_could_break_the_tree_around_the_leaf() {
        let ps = PageSize::new(4096).unwrap();
        let btree_ref = BtreeRef::Table(TableId::new(2));
        let leaf = |rows: &[(i64, &[u8])]| build_leaf_table_page(rows, ps);
        let merge = |committed: &[u8], txn: &[u8]| {
            let base = leaf(&[(10, b"a"), (20, b"b")]);
            merge_leaf_table_pages_safe(&base, committed, txn, ps, 0, btree_ref, 16)
                .expect("disjoint cells")
        };

        // Each side deleted one of the two rows.
        assert_eq!(
            merge(&leaf(&[(20, b"b")]), &leaf(&[(10, b"a")])),
            LeafTableFastMergeOutcome::TreeShape
        );
        // The peer's page starts at 20 now; 5 and 15 may belong to its neighbour.
        for added in [5, 15] {
            let mut rows: Vec<(i64, &[u8])> = vec![(10, b"a"), (20, b"b"), (added, b"new")];
            rows.sort_by_key(|row| row.0);
            assert_eq!(
                merge(&leaf(&[(20, b"b"), (30, b"c")]), &leaf(&rows)),
                LeafTableFastMergeOutcome::TreeShape,
                "adding {added}"
            );
        }
        // Rows between and after the peer's still merge, and so does a delete
        // that leaves the page a row.
        for (txn, changed) in [
            (leaf(&[(10, b"a"), (15, b"new"), (20, b"b")]), 15),
            (leaf(&[(10, b"a"), (20, b"b"), (25, b"new")]), 25),
            (leaf(&[(20, b"b")]), 10),
        ] {
            let outcome = merge(&leaf(&[(10, b"a"), (20, b"b"), (30, b"c")]), &txn);
            assert!(
                matches!(&outcome, LeafTableFastMergeOutcome::Merged { txn_changed_rowids, .. }
                    if *txn_changed_rowids == [changed]),
                "changing {changed}: {outcome:?}"
            );
        }
    }

    /// An index over one byte, where 0 stands for NULL. An entry is the key, the
    /// rowid and two bytes of padding.
    struct ByteIndex {
        descending: bool,
        unique: bool,
    }

    impl IndexLeafOrder for ByteIndex {
        fn compare(&self, lhs: &[u8], rhs: &[u8]) -> Ordering {
            let by_key = lhs[0].cmp(&rhs[0]);
            let by_key = if self.descending {
                by_key.reverse()
            } else {
                by_key
            };
            by_key.then(lhs[1].cmp(&rhs[1]))
        }

        fn same_unique_key(&self, lhs: &[u8], rhs: &[u8]) -> bool {
            self.unique && lhs[0] != 0 && lhs[0] == rhs[0]
        }
    }

    const PLAIN: ByteIndex = ByteIndex {
        descending: false,
        unique: false,
    };
    const UNIQUE: ByteIndex = ByteIndex {
        descending: false,
        unique: true,
    };

    impl ByteIndex {
        /// The leaf that holds `entries` (key, rowid).
        fn leaf(&self, entries: &[(u8, u8)]) -> Vec<u8> {
            let mut stored: Vec<[u8; 5]> = entries
                .iter()
                .map(|&(key, rowid)| [4, key, rowid, 0, 0])
                .collect();
            stored.sort_by(|lhs, rhs| self.compare(&lhs[1..], &rhs[1..]));
            let cells: Vec<&[u8]> = stored.iter().map(<[u8; 5]>::as_slice).collect();
            repack_leaf_slices_canonical(BTreePageType::LeafIndex, &cells, default_page_size(), 0)
                .expect("the entries fit")
        }

        fn merge(
            &self,
            base: &[(u8, u8)],
            committed: &[(u8, u8)],
            txn: &[(u8, u8)],
        ) -> Result<MergedIndexLeaf, IndexLeafMergeRefusal> {
            merge_leaf_index_pages_safe(
                &self.leaf(base),
                &self.leaf(committed),
                &self.leaf(txn),
                default_page_size(),
                0,
                self,
                16,
            )
        }
    }

    fn plus(entries: &[(u8, u8)], added: &[(u8, u8)]) -> Vec<(u8, u8)> {
        entries.iter().chain(added).copied().collect()
    }

    #[test]
    fn an_index_leaf_merge_holds_what_both_added_and_nothing_either_removed() {
        let base = [(10, 1), (20, 2), (30, 3)];
        for descending in [false, true] {
            let index = ByteIndex {
                descending,
                unique: true,
            };
            // Every place for the peer's entry against every place for ours.
            for theirs in [5, 9, 15, 19, 25, 29, 35, 39] {
                for ours in [6, 8, 16, 18, 26, 28, 36, 38] {
                    let (theirs, ours) = ((theirs, 7), (ours, 8));
                    let merged = index
                        .merge(&base, &plus(&base, &[theirs]), &plus(&base[1..], &[ours]))
                        .expect("disjoint entries");
                    let mut held = plus(&base[1..], &[theirs, ours]);
                    assert_eq!(
                        merged.page,
                        index.leaf(&held),
                        "descending={descending} theirs={theirs:?} ours={ours:?}"
                    );
                    assert_eq!(merged.changed_entries, 2);
                    held.sort_unstable();
                    if descending {
                        held.reverse();
                    }
                    let (first, last) = (held[0], held[held.len() - 1]);
                    assert_eq!(merged.first, [first.0, first.1, 0, 0]);
                    assert_eq!(merged.last, [last.0, last.1, 0, 0]);
                }
            }
        }
    }

    #[test]
    fn an_index_leaf_merge_refuses_a_unique_key_from_both_writers() {
        let (base, theirs, ours) = ([(10, 1)], [(10, 1), (20, 2)], [(10, 1), (20, 3)]);
        assert_eq!(
            UNIQUE.merge(&base, &theirs, &ours),
            Err(IndexLeafMergeRefusal::DuplicateKey)
        );
        // Not a duplicate in a plain index, nor when the key is NULL.
        assert!(PLAIN.merge(&base, &theirs, &ours).is_ok());
        let null = |rowid| [(0, rowid), (10, 1)];
        assert!(UNIQUE.merge(&base, &null(2), &null(3)).is_ok());
    }

    #[test]
    fn an_index_leaf_merge_refuses_what_it_cannot_decide() {
        let base = [(10, 1), (20, 2)];
        // Both removed the same entry; one removed each of the two.
        assert_eq!(
            PLAIN.merge(&base, &base[1..], &base[1..]),
            Err(IndexLeafMergeRefusal::Overlap)
        );
        assert_eq!(
            PLAIN.merge(&base, &base[1..], &base[..1]),
            Err(IndexLeafMergeRefusal::TreeShape)
        );
        let many: Vec<(u8, u8)> = (100..120).map(|key| (key, 9)).collect();
        assert_eq!(
            PLAIN.merge(&base, &base[1..], &plus(&base, &many)),
            Err(IndexLeafMergeRefusal::IntentBudgetExceeded)
        );
        // Entries that are not in the order the index claims.
        let leaves = ByteIndex {
            descending: true,
            unique: false,
        };
        assert_eq!(
            merge_leaf_index_pages_safe(
                &leaves.leaf(&base),
                &leaves.leaf(&base),
                &leaves.leaf(&plus(&base, &[(15, 4)])),
                default_page_size(),
                0,
                &PLAIN,
                16,
            ),
            Err(IndexLeafMergeRefusal::UnsupportedLayout)
        );

        // Entries too large to share a page, and one too large for any page.
        let ps = PageSize::new(512).unwrap();
        let leaf = |entries: &[(u8, usize)]| {
            let mut page = vec![0u8; 512];
            page[0] = 0x0A;
            page[4] = u8::try_from(entries.len()).unwrap();
            let mut offset = 512;
            for (slot, &(key, len)) in entries.iter().enumerate() {
                // Of a 200-byte entry, 39 bytes stay on a page of this size,
                // before the number of its overflow page.
                let stored = if len > 102 { 39 + 4 } else { len };
                offset -= stored + 2;
                page[offset..offset + 3].copy_from_slice(&[
                    0x80 | u8::try_from(len >> 7).unwrap(),
                    u8::try_from(len & 0x7f).unwrap(),
                    key,
                ]);
                page[8 + slot * 2..10 + slot * 2]
                    .copy_from_slice(&u16::try_from(offset).unwrap().to_be_bytes());
            }
            page
        };
        let merge = |committed: &[(u8, usize)], txn: &[(u8, usize)]| {
            let base = leaf(&[(10, 100), (20, 100)]);
            merge_leaf_index_pages_safe(&base, &leaf(committed), &leaf(txn), ps, 0, &PLAIN, 16)
                .map(|_| ())
        };
        let (first, second) = ((10, 100), (20, 100));
        assert_eq!(
            merge(&[first, second, (30, 100)], &[first, second, (40, 100)]),
            Ok(())
        );
        assert_eq!(
            merge(
                &[first, second, (30, 100), (31, 100)],
                &[first, second, (40, 100)]
            ),
            Err(IndexLeafMergeRefusal::NoRoom)
        );
        assert_eq!(
            merge(&[first, second, (30, 100)], &[first, second, (40, 200)]),
            Err(IndexLeafMergeRefusal::OverflowCell)
        );
    }

    #[test]
    fn an_index_interior_page_routes_an_entry_between_its_separators() {
        let mut page = vec![0u8; default_page_size().as_usize()];
        page[0] = 0x02;
        page[4] = 2;
        page[8..12].copy_from_slice(&7u32.to_be_bytes());
        for (slot, (child, key)) in [(5u32, 10u8), (6, 20)].into_iter().enumerate() {
            let offset = 100 + slot * 20;
            page[12 + slot * 2..14 + slot * 2]
                .copy_from_slice(&u16::try_from(offset).unwrap().to_be_bytes());
            page[offset..offset + 4].copy_from_slice(&child.to_be_bytes());
            page[offset + 4..offset + 9].copy_from_slice(&[4, key, 1, 0, 0]);
        }
        let route = |key: u8| {
            index_interior_route(&page, &[key, 2, 0, 0], default_page_size(), 0, &PLAIN).map(
                |route| {
                    (
                        route.child.get(),
                        route.before.map(|entry| entry[0]),
                        route.after.map(|entry| entry[0]),
                    )
                },
            )
        };
        assert_eq!(route(5), Some((5, None, Some(10))));
        assert_eq!(route(15), Some((6, Some(10), Some(20))));
        assert_eq!(route(25), Some((7, Some(20), None)));
        // An entry the page holds itself leads to no leaf.
        let held = [10, 1, 0, 0];
        assert_eq!(
            index_interior_route(&page, &held, default_page_size(), 0, &PLAIN),
            None
        );
        assert_eq!(
            index_interior_route(
                &PLAIN.leaf(&[(10, 1)]),
                &held,
                default_page_size(),
                0,
                &PLAIN
            ),
            None
        );
    }
}
