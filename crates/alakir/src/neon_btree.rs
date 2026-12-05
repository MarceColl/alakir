//! Pure 4 KiB paged B+Tree index engine stored natively on Mini-Neon pages (`PageId(index_rel, blkno)`).
//!
//! Design properties:
//! - Compact CBOR encoding inside fixed 4 KiB (`PAGE_SIZE`) pages (`AKBT` magic + u32 len + payload).
//! - Entries are ordered strictly by `(key_tuple, RowTid)` so duplicate keys split cleanly across
//!   multiple leaves without overflow chains.
//! - Mutations (`insert`, `remove`) only touch and emit dirty 4 KiB page images along the root-to-leaf
//!   path (`O(height)` reads, `1..=height+1` dirty pages written).
//! - Reads (`point_lookup`, `range_scan`) traverse `O(height)` pages + linked `next_leaf` siblings,
//!   so cold-compute point lookups read ~2–3 pages instead of scanning the entire heap table.
//! - All writes go through the caller's page overlay (`staged: BTreeMap<PageId, Vec<u8>>`), giving
//!   atomic `BEGIN`/`SAVEPOINT`/`ROLLBACK`, `AT LSN` time-travel, and zero-copy branches for free.

use std::cmp::Ordering;
use std::io;

use alakir_core::safekeeper::PAGE_SIZE;
use serde::{Deserialize, Serialize};

use crate::neon_sql::{IndexBound, SqlVal};
use crate::runtime::BoxFuture;

const BTREE_MAGIC: &[u8; 4] = b"AKBT";
const BTREE_HEADER_LEN: usize = 8;
const MAX_BTREE_PAYLOAD: usize = PAGE_SIZE - BTREE_HEADER_LEN;
pub const BTREE_FORMAT_VERSION: u8 = 1;

/// Physical pointer to a row inside a table's 4 KiB `HeapPage` (`blkno`, `slot`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct RowTid {
    pub blkno: u32,
    pub slot: u16,
}

impl RowTid {
    pub const MIN: Self = Self { blkno: 0, slot: 0 };
    pub const MAX: Self = Self {
        blkno: u32::MAX,
        slot: u16::MAX,
    };

    pub const fn new(blkno: u32, slot: u16) -> Self {
        Self { blkno, slot }
    }
}

/// Compact CBOR-serializable index key value whose total `Ord` matches [`SqlVal::cmp_total`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IndexVal {
    Null,
    Bool(bool),
    Int(i64),
    FloatBits(u64),
    Text(String),
    Timestamptz(i64),
    Interval(i32, i64),
    Array(Vec<IndexVal>),
    Jsonb(String),
}

impl IndexVal {
    pub fn from_sql_val(v: &SqlVal) -> Self {
        match v {
            SqlVal::Null => Self::Null,
            SqlVal::Bool(b) => Self::Bool(*b),
            SqlVal::Int(n) => Self::Int(*n),
            SqlVal::Float(f) => Self::FloatBits(if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            }),
            SqlVal::Text(s) => Self::Text(s.clone()),
            SqlVal::Timestamptz(us) => Self::Timestamptz(*us),
            SqlVal::Interval { months, micros } => Self::Interval(*months, *micros),
            SqlVal::Array(arr) => Self::Array(arr.iter().map(Self::from_sql_val).collect()),
            SqlVal::Jsonb(j) => Self::Jsonb(j.to_string()),
        }
    }

    pub fn to_sql_val(&self) -> SqlVal {
        match self {
            Self::Null => SqlVal::Null,
            Self::Bool(b) => SqlVal::Bool(*b),
            Self::Int(n) => SqlVal::Int(*n),
            Self::FloatBits(bits) => SqlVal::Float(f64::from_bits(*bits)),
            Self::Text(s) => SqlVal::Text(s.clone()),
            Self::Timestamptz(us) => SqlVal::Timestamptz(*us),
            Self::Interval(months, micros) => SqlVal::Interval {
                months: *months,
                micros: *micros,
            },
            Self::Array(arr) => SqlVal::Array(arr.iter().map(Self::to_sql_val).collect()),
            Self::Jsonb(s) => SqlVal::Jsonb(
                serde_json::from_str(s).unwrap_or_else(|_| serde_json::Value::String(s.clone())),
            ),
        }
    }
}

impl PartialEq for IndexVal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for IndexVal {}
impl PartialOrd for IndexVal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for IndexVal {
    fn cmp(&self, other: &Self) -> Ordering {
        // Fast path for identical primitive variants (zero allocation!).
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Greater,
            (_, Self::Null) => Ordering::Less,
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Text(a), Self::Text(b)) => a.cmp(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Timestamptz(a), Self::Timestamptz(b)) => a.cmp(b),
            (Self::FloatBits(a), Self::FloatBits(b)) => {
                f64::from_bits(*a).total_cmp(&f64::from_bits(*b))
            }
            _ => self.to_sql_val().cmp_total(&other.to_sql_val()),
        }
    }
}

pub fn sql_tuple_to_index_key(vals: &[SqlVal]) -> Vec<IndexVal> {
    vals.iter().map(IndexVal::from_sql_val).collect()
}

/// Composite B+Tree entry key `(indexed_columns_tuple, physical_row_tid)`.
pub type BTreeEntryKey = (Vec<IndexVal>, RowTid);

/// Page 0 metadata header for a paged 4 KiB Mini-Neon B+Tree index relation.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct BTreeMetaPage {
    pub version: u8,
    pub root_blk: u32,
    pub nblocks: u32,
    pub height: u16,
    pub entry_count: u64,
    /// Table `meta.nblocks` recorded when this B+Tree was last updated.
    pub synced_nblocks: u32,
}

impl BTreeMetaPage {
    pub fn empty(synced_nblocks: u32) -> Self {
        Self {
            version: BTREE_FORMAT_VERSION,
            root_blk: 0,
            nblocks: 1, // block 0 is this meta page
            height: 0,
            entry_count: 0,
            synced_nblocks,
        }
    }

    pub fn is_initialized(&self) -> bool {
        self.version == BTREE_FORMAT_VERSION && self.nblocks >= 1
    }
}

/// Internal or leaf node stored on 4 KiB blocks `1..meta.nblocks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BTreeNode {
    Leaf {
        entries: Vec<BTreeEntryKey>,
        /// Right sibling leaf block (`0` = rightmost leaf).
        next_leaf: u32,
    },
    Internal {
        /// Separator keys: `children.len() == sep_keys.len() + 1`.
        /// All entries in `children[i]` are `< sep_keys[i]`;
        /// all entries in `children[i + 1]` are `>= sep_keys[i]`.
        sep_keys: Vec<BTreeEntryKey>,
        children: Vec<u32>,
    },
}

pub fn encode_btree_page<T: Serialize>(val: &T) -> io::Result<Vec<u8>> {
    let mut payload = Vec::new();
    ciborium::into_writer(val, &mut payload).map_err(io::Error::other)?;
    if payload.len() > MAX_BTREE_PAYLOAD {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "B+Tree page payload ({} bytes) exceeds 4 KiB page limit",
                payload.len()
            ),
        ));
    }
    let mut page = vec![0u8; PAGE_SIZE];
    page[..4].copy_from_slice(BTREE_MAGIC);
    page[4..8].copy_from_slice(&(payload.len() as u32).to_le_bytes());
    page[8..8 + payload.len()].copy_from_slice(&payload);
    Ok(page)
}

pub fn decode_btree_page<T: for<'de> Deserialize<'de>>(page: &[u8]) -> io::Result<Option<T>> {
    if page.len() < BTREE_HEADER_LEN {
        return Ok(None);
    }
    if &page[..4] == b"\0\0\0\0" {
        return Ok(None);
    }
    if &page[..4] != BTREE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid B+Tree page magic",
        ));
    }
    let len = u32::from_le_bytes([page[4], page[5], page[6], page[7]]) as usize;
    if len == 0 {
        return Ok(None);
    }
    if BTREE_HEADER_LEN + len > page.len() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt B+Tree page payload length",
        ));
    }
    let val = ciborium::from_reader(&page[BTREE_HEADER_LEN..BTREE_HEADER_LEN + len])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(val))
}

/// Narrow async 4 KiB page store abstraction (implemented by `NeonCompute` overlays and in-memory PBT stores).
pub trait BTreePageStore {
    fn read_page<'a>(&'a mut self, blkno: u32) -> BoxFuture<'a, io::Result<Vec<u8>>>;
    fn write_page(&mut self, blkno: u32, bytes: Vec<u8>);
}

async fn load_meta<S: BTreePageStore>(store: &mut S) -> io::Result<Option<BTreeMetaPage>> {
    let raw = store.read_page(0).await?;
    let meta: Option<BTreeMetaPage> = decode_btree_page(&raw)?;
    Ok(meta.filter(|m| m.is_initialized()))
}

async fn load_node<S: BTreePageStore>(store: &mut S, blkno: u32) -> io::Result<BTreeNode> {
    let raw = store.read_page(blkno).await?;
    decode_btree_page(&raw)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("empty B+Tree node blk {blkno}"),
        )
    })
}

fn child_index_for(sep_keys: &[BTreeEntryKey], target: &BTreeEntryKey) -> usize {
    // Find first separator > target; entries >= sep_keys[i] go to children[i + 1].
    match sep_keys.binary_search(target) {
        Ok(i) => i + 1,
        Err(i) => i,
    }
}

/// Compare an index key tuple against a prefix + optional range lower bound for descending to the
/// leftmost leaf that could match `(eq_prefix, low)`.
fn cmp_entry_to_lower(entry: &BTreeEntryKey, prefix: &[IndexVal], low: &IndexBound) -> Ordering {
    let k = prefix.len();
    for (i, pv) in prefix.iter().enumerate() {
        let Some(ev) = entry.0.get(i) else {
            return Ordering::Less;
        };
        match ev.cmp(pv) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }
    match low {
        IndexBound::Unbounded => Ordering::Greater, // entry matches prefix -> could be >= start
        IndexBound::Included(v) | IndexBound::Excluded(v) => {
            let lv = IndexVal::from_sql_val(v);
            match entry.0.get(k) {
                Some(ev) => match ev.cmp(&lv) {
                    Ordering::Equal => Ordering::Greater, // stay left to include earliest matching tid
                    ord => ord,
                },
                None => Ordering::Less,
            }
        }
    }
}

fn child_index_for_lower(
    sep_keys: &[BTreeEntryKey],
    prefix: &[IndexVal],
    low: &IndexBound,
) -> usize {
    // Descend to the leftmost child that could contain an entry matching (prefix, low).
    // If sep_keys[i] is strictly Less than lower bound, then everything in children[i] is < lower bound,
    // so we can skip children[i] and advance to i + 1.
    let mut lo = 0usize;
    let mut hi = sep_keys.len();
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if cmp_entry_to_lower(&sep_keys[mid], prefix, low) == Ordering::Less {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn entry_matches_range(
    key: &[IndexVal],
    prefix: &[IndexVal],
    low: &IndexBound,
    high: &IndexBound,
) -> RangeMatch {
    let k = prefix.len();
    if key.len() < k {
        return RangeMatch::Before;
    }
    for (i, pv) in prefix.iter().enumerate() {
        match key[i].cmp(pv) {
            Ordering::Less => return RangeMatch::Before,
            Ordering::Greater => return RangeMatch::PastEnd,
            Ordering::Equal => {}
        }
    }
    if matches!(low, IndexBound::Unbounded) && matches!(high, IndexBound::Unbounded) {
        return RangeMatch::Match;
    }
    let Some(col_val) = key.get(k) else {
        return RangeMatch::Before;
    };
    // NULLs never satisfy SQL range comparisons (`>`, `>=`, `<`, `<=`, `LIKE`).
    if matches!(col_val, IndexVal::Null) {
        return RangeMatch::PastEnd;
    }
    let low_ok = match low {
        IndexBound::Unbounded => true,
        IndexBound::Included(v) => col_val >= &IndexVal::from_sql_val(v),
        IndexBound::Excluded(v) => col_val > &IndexVal::from_sql_val(v),
    };
    if !low_ok {
        return RangeMatch::Before;
    }
    let high_ok = match high {
        IndexBound::Unbounded => true,
        IndexBound::Included(v) => col_val <= &IndexVal::from_sql_val(v),
        IndexBound::Excluded(v) => col_val < &IndexVal::from_sql_val(v),
    };
    if !high_ok {
        return RangeMatch::PastEnd;
    }
    RangeMatch::Match
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeMatch {
    Before,
    Match,
    PastEnd,
}

/// Check if this paged B+Tree exists and is initialized.
pub async fn btree_read_meta<S: BTreePageStore>(
    store: &mut S,
) -> io::Result<Option<BTreeMetaPage>> {
    load_meta(store).await
}

/// Bulk-build a fresh, balanced 4 KiB paged B+Tree from unsorted `(key_tuple, tid)` entries.
/// Packs leaves to ~75% capacity (`~3000` bytes) so subsequent single-row inserts don't immediately split.
pub fn btree_bulk_build<S: BTreePageStore>(
    store: &mut S,
    mut entries: Vec<BTreeEntryKey>,
    synced_nblocks: u32,
) -> io::Result<BTreeMetaPage> {
    entries.sort();
    entries.dedup();

    if entries.is_empty() {
        let meta = BTreeMetaPage::empty(synced_nblocks);
        store.write_page(0, encode_btree_page(&meta)?);
        return Ok(meta);
    }

    let entry_count = entries.len() as u64;
    let target_leaf_bytes = (MAX_BTREE_PAYLOAD * 3) / 4;

    // 1. Pack sorted entries into leaf pages (blocks 1..=num_leaves).
    let mut next_blk: u32 = 1;
    let mut leaves: Vec<(u32, Vec<BTreeEntryKey>)> = Vec::new();
    let mut cur_entries: Vec<BTreeEntryKey> = Vec::new();
    let mut approx_bytes: usize = 32;

    for entry in entries {
        let est = estimate_entry_bytes(&entry);
        let probe_over = !cur_entries.is_empty() && approx_bytes + est > target_leaf_bytes;
        if probe_over {
            let blk = next_blk;
            next_blk += 1;
            leaves.push((blk, std::mem::take(&mut cur_entries)));
            approx_bytes = 32;
        }
        cur_entries.push(entry);
        approx_bytes += est;

        // Exact safety check in case our byte estimate underestimated a large text key.
        let probe = BTreeNode::Leaf {
            entries: cur_entries.clone(),
            next_leaf: 0,
        };
        if encode_btree_page(&probe).is_err() {
            let popped = cur_entries.pop().unwrap();
            if cur_entries.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "single index key exceeds 4 KiB B+Tree page limit",
                ));
            }
            let blk = next_blk;
            next_blk += 1;
            leaves.push((blk, std::mem::take(&mut cur_entries)));
            cur_entries.push(popped);
            approx_bytes = 32 + estimate_entry_bytes(&cur_entries[0]);
            let single_probe = BTreeNode::Leaf {
                entries: cur_entries.clone(),
                next_leaf: 0,
            };
            encode_btree_page(&single_probe)?;
        }
    }
    if !cur_entries.is_empty() {
        let blk = next_blk;
        next_blk += 1;
        leaves.push((blk, cur_entries));
    }

    // Write linked leaf pages and collect `(first_key, blk)` for bottom-up internal tree building.
    let mut level: Vec<(BTreeEntryKey, u32)> = Vec::with_capacity(leaves.len());
    for i in 0..leaves.len() {
        let next_leaf = if i + 1 < leaves.len() {
            leaves[i + 1].0
        } else {
            0
        };
        let (blk, ref ents) = leaves[i];
        level.push((ents[0].clone(), blk));
        let node = BTreeNode::Leaf {
            entries: ents.clone(),
            next_leaf,
        };
        store.write_page(blk, encode_btree_page(&node)?);
    }

    // 2. Build internal node levels bottom-up until a single root remains.
    let mut height: u16 = 1;
    let target_internal_bytes = (MAX_BTREE_PAYLOAD * 3) / 4;
    while level.len() > 1 {
        height += 1;
        let mut next_level: Vec<(BTreeEntryKey, u32)> = Vec::new();
        let mut idx = 0usize;
        while idx < level.len() {
            let first_key = level[idx].0.clone();
            let mut children = vec![level[idx].1];
            let mut sep_keys: Vec<BTreeEntryKey> = Vec::new();
            let mut approx = 32usize;
            idx += 1;

            while idx < level.len() {
                let (ref k, cblk) = level[idx];
                let est = estimate_entry_bytes(k) + 6;
                if !sep_keys.is_empty() && approx + est > target_internal_bytes {
                    break;
                }
                sep_keys.push(k.clone());
                children.push(cblk);
                approx += est;
                let probe = BTreeNode::Internal {
                    sep_keys: sep_keys.clone(),
                    children: children.clone(),
                };
                if encode_btree_page(&probe).is_err() {
                    sep_keys.pop();
                    children.pop();
                    if sep_keys.is_empty() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "index separator key exceeds 4 KiB B+Tree page limit",
                        ));
                    }
                    break;
                }
                idx += 1;
            }

            // Avoid a degenerate 1-child trailing internal node by stealing one child from the
            // previous sibling? Even simpler: if `level.len() - idx == 1`, that single trailing
            // child will still be handled cleanly because internal nodes with 0 sep_keys & 1 child
            // are valid during bottom-up packing (and never exceed height).
            let blk = next_blk;
            next_blk += 1;
            let node = BTreeNode::Internal { sep_keys, children };
            store.write_page(blk, encode_btree_page(&node)?);
            next_level.push((first_key, blk));
        }
        level = next_level;
    }

    let meta = BTreeMetaPage {
        version: BTREE_FORMAT_VERSION,
        root_blk: level[0].1,
        nblocks: next_blk,
        height,
        entry_count,
        synced_nblocks,
    };
    store.write_page(0, encode_btree_page(&meta)?);
    Ok(meta)
}

fn estimate_entry_bytes(entry: &BTreeEntryKey) -> usize {
    let mut n = 16usize;
    for v in &entry.0 {
        n += match v {
            IndexVal::Null | IndexVal::Bool(_) => 4,
            IndexVal::Int(_) | IndexVal::FloatBits(_) | IndexVal::Timestamptz(_) => 12,
            IndexVal::Interval(_, _) => 20,
            IndexVal::Text(s) | IndexVal::Jsonb(s) => s.len() + 6,
            IndexVal::Array(a) => a.len() * 12 + 8,
        };
    }
    n
}

/// Insert `(key, tid)` into the paged B+Tree, emitting ONLY dirty/split 4 KiB pages.
/// Returns `true` if the entry was newly inserted (false if `(key, tid)` already existed).
pub async fn btree_insert<S: BTreePageStore>(
    store: &mut S,
    key: Vec<IndexVal>,
    tid: RowTid,
    synced_nblocks: u32,
) -> io::Result<bool> {
    let mut meta = load_meta(store)
        .await?
        .unwrap_or_else(|| BTreeMetaPage::empty(synced_nblocks));

    let entry: BTreeEntryKey = (key, tid);

    // Empty tree -> allocate block 1 as root leaf.
    if meta.root_blk == 0 {
        let leaf_blk = meta.nblocks.max(1);
        let leaf = BTreeNode::Leaf {
            entries: vec![entry],
            next_leaf: 0,
        };
        store.write_page(leaf_blk, encode_btree_page(&leaf)?);
        meta.root_blk = leaf_blk;
        meta.nblocks = leaf_blk + 1;
        meta.height = 1;
        meta.entry_count = 1;
        meta.synced_nblocks = synced_nblocks;
        store.write_page(0, encode_btree_page(&meta)?);
        return Ok(true);
    }

    // 1. Descend root -> leaf recording the ancestor path.
    let mut path: Vec<(u32, usize)> = Vec::with_capacity(meta.height as usize);
    let mut cur_blk = meta.root_blk;
    let mut leaf_entries;
    let leaf_next;
    loop {
        match load_node(store, cur_blk).await? {
            BTreeNode::Leaf { entries, next_leaf } => {
                leaf_entries = entries;
                leaf_next = next_leaf;
                break;
            }
            BTreeNode::Internal { sep_keys, children } => {
                let ci = child_index_for(&sep_keys, &entry);
                let next_child = children[ci];
                path.push((cur_blk, ci));
                cur_blk = next_child;
            }
        }
    }

    // 2. Insert into leaf in sorted position.
    let pos = match leaf_entries.binary_search(&entry) {
        Ok(_) => {
            if meta.synced_nblocks != synced_nblocks {
                meta.synced_nblocks = synced_nblocks;
                store.write_page(0, encode_btree_page(&meta)?);
            }
            return Ok(false);
        }
        Err(i) => i,
    };
    leaf_entries.insert(pos, entry);

    let updated_leaf = BTreeNode::Leaf {
        entries: leaf_entries,
        next_leaf: leaf_next,
    };

    // Fast path: fits in the existing 4 KiB leaf page -> 1 dirty leaf page + meta page!
    if let Ok(encoded) = encode_btree_page(&updated_leaf) {
        store.write_page(cur_blk, encoded);
        meta.entry_count = meta.entry_count.saturating_add(1);
        meta.synced_nblocks = synced_nblocks;
        store.write_page(0, encode_btree_page(&meta)?);
        return Ok(true);
    }

    // 3. Leaf overflow -> split leaf into left (`cur_blk`) and right (`new_blk`), propagate separator up.
    let BTreeNode::Leaf {
        mut entries,
        next_leaf,
    } = updated_leaf
    else {
        unreachable!();
    };
    if entries.len() < 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "single index key exceeds 4 KiB B+Tree page limit",
        ));
    }
    let split_at = entries.len() / 2;
    let right_entries = entries.split_off(split_at);
    let mut promoted_key = right_entries[0].clone();
    let mut promoted_right_blk = meta.nblocks;
    meta.nblocks += 1;

    let left_node = BTreeNode::Leaf {
        entries,
        next_leaf: promoted_right_blk,
    };
    let right_node = BTreeNode::Leaf {
        entries: right_entries,
        next_leaf,
    };
    store.write_page(cur_blk, encode_btree_page(&left_node)?);
    store.write_page(promoted_right_blk, encode_btree_page(&right_node)?);

    // 4. Propagate split up the ancestor stack.
    let mut left_child_blk = cur_blk;
    while let Some((parent_blk, child_idx)) = path.pop() {
        let BTreeNode::Internal {
            mut sep_keys,
            mut children,
        } = load_node(store, parent_blk).await?
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected internal B+Tree node on ancestor path",
            ));
        };
        sep_keys.insert(child_idx, promoted_key);
        children.insert(child_idx + 1, promoted_right_blk);

        let updated_parent = BTreeNode::Internal { sep_keys, children };
        if let Ok(encoded) = encode_btree_page(&updated_parent) {
            store.write_page(parent_blk, encoded);
            meta.entry_count = meta.entry_count.saturating_add(1);
            meta.synced_nblocks = synced_nblocks;
            store.write_page(0, encode_btree_page(&meta)?);
            return Ok(true);
        }

        // Split internal node in half and promote the middle separator key!
        let BTreeNode::Internal {
            mut sep_keys,
            mut children,
        } = updated_parent
        else {
            unreachable!();
        };
        if sep_keys.len() < 3 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "internal B+Tree node keys exceed 4 KiB page limit",
            ));
        }
        let mid = sep_keys.len() / 2;
        let right_seps = sep_keys.split_off(mid + 1);
        let mid_sep = sep_keys.pop().unwrap();
        let right_children = children.split_off(mid + 1);

        let new_parent_right = meta.nblocks;
        meta.nblocks += 1;

        let left_internal = BTreeNode::Internal { sep_keys, children };
        let right_internal = BTreeNode::Internal {
            sep_keys: right_seps,
            children: right_children,
        };
        store.write_page(parent_blk, encode_btree_page(&left_internal)?);
        store.write_page(new_parent_right, encode_btree_page(&right_internal)?);

        left_child_blk = parent_blk;
        promoted_key = mid_sep;
        promoted_right_blk = new_parent_right;
    }

    // Root split -> allocate a brand-new root internal node and bump tree height!
    let new_root_blk = meta.nblocks;
    meta.nblocks += 1;
    let new_root = BTreeNode::Internal {
        sep_keys: vec![promoted_key],
        children: vec![left_child_blk, promoted_right_blk],
    };
    store.write_page(new_root_blk, encode_btree_page(&new_root)?);
    meta.root_blk = new_root_blk;
    meta.height = meta.height.saturating_add(1);
    meta.entry_count = meta.entry_count.saturating_add(1);
    meta.synced_nblocks = synced_nblocks;
    store.write_page(0, encode_btree_page(&meta)?);
    Ok(true)
}

/// Remove `(key, tid)` from the paged B+Tree (`O(height)` page reads, 1 dirty leaf page written).
/// Returns `true` if the entry was found and removed.
pub async fn btree_remove<S: BTreePageStore>(
    store: &mut S,
    key: &[IndexVal],
    tid: RowTid,
    synced_nblocks: u32,
) -> io::Result<bool> {
    let Some(mut meta) = load_meta(store).await? else {
        return Ok(false);
    };
    if meta.root_blk == 0 {
        if meta.synced_nblocks != synced_nblocks {
            meta.synced_nblocks = synced_nblocks;
            store.write_page(0, encode_btree_page(&meta)?);
        }
        return Ok(false);
    }

    let target: BTreeEntryKey = (key.to_vec(), tid);
    let mut cur_blk = meta.root_blk;
    loop {
        match load_node(store, cur_blk).await? {
            BTreeNode::Leaf {
                mut entries,
                next_leaf,
            } => {
                if let Ok(idx) = entries.binary_search(&target) {
                    entries.remove(idx);
                    let updated = BTreeNode::Leaf { entries, next_leaf };
                    store.write_page(cur_blk, encode_btree_page(&updated)?);
                    meta.entry_count = meta.entry_count.saturating_sub(1);
                    meta.synced_nblocks = synced_nblocks;
                    store.write_page(0, encode_btree_page(&meta)?);
                    return Ok(true);
                }
                if meta.synced_nblocks != synced_nblocks {
                    meta.synced_nblocks = synced_nblocks;
                    store.write_page(0, encode_btree_page(&meta)?);
                }
                return Ok(false);
            }
            BTreeNode::Internal { sep_keys, children } => {
                let ci = child_index_for(&sep_keys, &target);
                cur_blk = children[ci];
            }
        }
    }
}

/// Exact point lookup for `key` returning all matching `RowTid`s in sorted order (`O(height + K)`).
pub async fn btree_point_lookup<S: BTreePageStore>(
    store: &mut S,
    key: &[IndexVal],
) -> io::Result<Vec<RowTid>> {
    btree_range_scan(store, key, &IndexBound::Unbounded, &IndexBound::Unbounded).await
}

/// Prefix + optional range scan over the paged 4 KiB B+Tree (`O(height + K)` page reads).
pub async fn btree_range_scan<S: BTreePageStore>(
    store: &mut S,
    eq_prefix: &[IndexVal],
    low: &IndexBound,
    high: &IndexBound,
) -> io::Result<Vec<RowTid>> {
    let Some(meta) = load_meta(store).await? else {
        return Ok(Vec::new());
    };
    if meta.root_blk == 0 || meta.entry_count == 0 {
        return Ok(Vec::new());
    }

    // Descend root -> leftmost candidate leaf.
    let mut cur_blk = meta.root_blk;
    loop {
        match load_node(store, cur_blk).await? {
            BTreeNode::Leaf { entries, next_leaf } => {
                let mut out = Vec::new();
                let mut blk_entries = entries;
                let mut next = next_leaf;
                let mut visited_leaves = 0u32;
                let max_leaves = meta.nblocks.max(1);

                loop {
                    visited_leaves += 1;
                    if visited_leaves > max_leaves {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "B+Tree leaf cycle detected",
                        ));
                    }
                    let mut stop = false;
                    for (ekey, tid) in &blk_entries {
                        match entry_matches_range(ekey, eq_prefix, low, high) {
                            RangeMatch::Before => {}
                            RangeMatch::Match => out.push(*tid),
                            RangeMatch::PastEnd => {
                                stop = true;
                                break;
                            }
                        }
                    }
                    if stop || next == 0 {
                        break;
                    }
                    match load_node(store, next).await? {
                        BTreeNode::Leaf {
                            entries: ne,
                            next_leaf: nl,
                        } => {
                            blk_entries = ne;
                            next = nl;
                        }
                        BTreeNode::Internal { .. } => {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "B+Tree next_leaf pointed to internal node",
                            ));
                        }
                    }
                }
                return Ok(out);
            }
            BTreeNode::Internal { sep_keys, children } => {
                let ci = child_index_for_lower(&sep_keys, eq_prefix, low);
                cur_blk = children[ci];
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};

    struct MemPageStore {
        pages: BTreeMap<u32, Vec<u8>>,
        reads: usize,
        writes: usize,
    }

    impl MemPageStore {
        fn new() -> Self {
            Self {
                pages: BTreeMap::new(),
                reads: 0,
                writes: 0,
            }
        }
    }

    impl BTreePageStore for MemPageStore {
        fn read_page<'a>(&'a mut self, blkno: u32) -> BoxFuture<'a, io::Result<Vec<u8>>> {
            self.reads += 1;
            let bytes = self
                .pages
                .get(&blkno)
                .cloned()
                .unwrap_or_else(|| vec![0u8; PAGE_SIZE]);
            Box::pin(async move { Ok(bytes) })
        }

        fn write_page(&mut self, blkno: u32, bytes: Vec<u8>) {
            assert_eq!(bytes.len(), PAGE_SIZE);
            self.writes += 1;
            self.pages.insert(blkno, bytes);
        }
    }

    #[tokio::test]
    async fn btree_splits_multilevel_and_reads_o_height_pages() {
        let mut store = MemPageStore::new();
        let mut reference: BTreeMap<Vec<IndexVal>, BTreeSet<RowTid>> = BTreeMap::new();

        // Insert 1,200 composite keys -> forces multi-level splits (height >= 2).
        for i in 0..1_200i64 {
            let key = vec![
                IndexVal::Int(i % 40),
                IndexVal::Text(format!("slug-{i:06}-padding-to-grow-pages")),
            ];
            let tid = RowTid::new((i / 20) as u32, (i % 20) as u16);
            assert!(
                btree_insert(&mut store, key.clone(), tid, 60)
                    .await
                    .unwrap()
            );
            reference.entry(key).or_default().insert(tid);
        }

        let meta = btree_read_meta(&mut store).await.unwrap().unwrap();
        assert_eq!(meta.entry_count, 1_200);
        assert!(
            meta.height >= 2,
            "expected multi-level tree, got height={}",
            meta.height
        );
        assert!(meta.nblocks > 10);

        // Point lookup MUST read only O(height) pages (<= 6 reads, NOT all 10+ pages!).
        let before_reads = store.reads;
        let target = vec![
            IndexVal::Int(17),
            IndexVal::Text("slug-000577-padding-to-grow-pages".into()),
        ];
        let hits = btree_point_lookup(&mut store, &target).await.unwrap();
        let reads_used = store.reads - before_reads;
        assert_eq!(hits, vec![RowTid::new(577 / 20, (577 % 20) as u16)]);
        assert!(
            reads_used <= (meta.height as usize) + 3,
            "point lookup read {reads_used} pages on height {} tree",
            meta.height
        );

        // Prefix + range scan equivalence against reference BTreeMap.
        let low = IndexBound::Included(SqlVal::Text("slug-000200".into()));
        let high = IndexBound::Excluded(SqlVal::Text("slug-000800".into()));
        let prefix = vec![IndexVal::Int(5)];
        let got = btree_range_scan(&mut store, &prefix, &low, &high)
            .await
            .unwrap();
        let mut expected: Vec<RowTid> = Vec::new();
        for (k, tids) in &reference {
            if k[0] == IndexVal::Int(5)
                && k[1] >= IndexVal::Text("slug-000200".into())
                && k[1] < IndexVal::Text("slug-000800".into())
            {
                expected.extend(tids.iter().copied());
            }
        }
        assert_eq!(got, expected);
    }

    #[tokio::test]
    async fn pbt_btree_matches_reference_across_random_inserts_deletes_and_bulk_builds() {
        for seed in 1u64..=8 {
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut next_u64 = || {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                rng
            };

            let mut store = MemPageStore::new();
            let mut model: BTreeSet<BTreeEntryKey> = BTreeSet::new();

            // Seed with a bulk build on even seeds, start empty on odd seeds.
            if seed % 2 == 0 {
                let mut init = Vec::new();
                for i in 0..350u32 {
                    let k = vec![
                        IndexVal::Int((next_u64() % 25) as i64),
                        IndexVal::Int((next_u64() % 100) as i64),
                    ];
                    let tid = RowTid::new(i / 10, (i % 10) as u16);
                    init.push((k.clone(), tid));
                    model.insert((k, tid));
                }
                let meta = btree_bulk_build(&mut store, init, 35).unwrap();
                assert_eq!(meta.entry_count as usize, model.len());
            }

            // Interleave 600 random inserts, deletes, duplicate-key inserts, and range scans.
            for step in 0..600u32 {
                let op = next_u64() % 10;
                if op < 6 || model.is_empty() {
                    let k = vec![
                        IndexVal::Int((next_u64() % 25) as i64),
                        IndexVal::Int((next_u64() % 100) as i64),
                    ];
                    let tid = RowTid::new(step / 8, (step % 8) as u16);
                    let inserted = btree_insert(&mut store, k.clone(), tid, 80).await.unwrap();
                    let expected = model.insert((k, tid));
                    assert_eq!(inserted, expected);
                } else {
                    let pick = (next_u64() as usize) % model.len();
                    let (k, tid) = model.iter().nth(pick).unwrap().clone();
                    let removed = btree_remove(&mut store, &k, tid, 80).await.unwrap();
                    assert!(removed);
                    assert!(model.remove(&(k, tid)));
                }

                if step % 60 == 59 {
                    let p0 = IndexVal::Int((next_u64() % 25) as i64);
                    let lo_v = (next_u64() % 60) as i64;
                    let hi_v = lo_v + (next_u64() % 50) as i64;
                    let low = IndexBound::Included(SqlVal::Int(lo_v));
                    let high = IndexBound::Included(SqlVal::Int(hi_v));
                    let got = btree_range_scan(&mut store, std::slice::from_ref(&p0), &low, &high)
                        .await
                        .unwrap();
                    let expected: Vec<RowTid> = model
                        .iter()
                        .filter(|(k, _)| {
                            k[0] == p0 && k[1] >= IndexVal::Int(lo_v) && k[1] <= IndexVal::Int(hi_v)
                        })
                        .map(|(_, t)| *t)
                        .collect();
                    assert_eq!(got, expected, "seed={seed} step={step}");
                }
            }

            // Full scan equivalence at end!
            let all_got = btree_range_scan(
                &mut store,
                &[],
                &IndexBound::Unbounded,
                &IndexBound::Unbounded,
            )
            .await
            .unwrap();
            let all_expected: Vec<RowTid> = model.iter().map(|(_, t)| *t).collect();
            assert_eq!(all_got, all_expected, "seed={seed} final full scan");
        }
    }
}
