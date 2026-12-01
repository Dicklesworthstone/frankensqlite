//! bd-v9e8q keeper: write skew through a read whose b-tree pages changed shape
//! after the reader's snapshot.
//!
//! Split cases (three transactions, all `BEGIN CONCURRENT` on one file):
//! - R reads `t` (a rowid range, `max(id)`, an index range, or a missing rowid);
//!   in R's snapshot those keys live on leaf L, and R's read witnesses name L.
//! - X splits L (inserts that overflow it) and commits.
//! - W begins after X, reads the `u` row, and inserts a key inside R's read into
//!   a page that was not in the b-tree when R read: a page X's split created.
//! - R updates the `u` row that W read.
//!
//! W -rw-> R (through `u`) and R -rw-> W (through `t`) form a cycle, so SSI
//! must refuse R or W. W's write touches no page R read, so the refusal cannot
//! come from a direct R -rw-> W edge.
//!
//! Multi-leaf cases (two transactions, no X): R's range read spans two leaves
//! and W inserts into the leaf R reached by stepping across the separator.
//!
//! Every run checks its own shape with a page map (the database file overlaid
//! with the committed frames of its WAL, parsed here): where W's key routes,
//! whether that page existed when R read, and that it has room, so W's insert
//! splits nothing. W's read of `u` must see R's pre-update value, so R and W
//! are concurrent. A control run of the same schedule without W's read of `u`
//! (no cycle) must commit both, so a refusal in the cycle runs comes from the
//! cycle and not from an unrelated conflict.

use std::collections::BTreeSet;
use std::fmt;
use std::path::Path;

use fsqlite::{Connection, FrankenError, SqliteValue};

const PAGE_SIZE: i64 = 1024;
/// Rows in `t` before any transaction runs; prime to 37, the insert stride.
const ROWS: i64 = 256;
const INSERT_STRIDE: i64 = 37;
const STEP: i64 = 10;
const PAD_BYTES: i64 = 150;
const R_WRITE: &str = "UPDATE u SET v = v + 1 WHERE id = 1;";
const W_READ: &str = "SELECT v FROM u WHERE id = 1;";

mod page_map {
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};

    const WAL_MAGIC_LE: u32 = 0x377f_0682;
    const WAL_MAGIC_BE: u32 = 0x377f_0683;

    /// The database as a new reader would see it: the main file's pages
    /// overlaid, in log order, with every committed frame of the current WAL
    /// generation.
    pub struct Image {
        /// The page size the database header (or the WAL header) states.
        pub page_size: usize,
        pages: BTreeMap<u32, Vec<u8>>,
    }

    /// One b-tree: every page reachable from its root, and its leaves in key
    /// order with their keys (rowids, or the first field of index entries).
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Tree {
        pub pages: BTreeSet<u32>,
        pub leaves: Vec<Leaf>,
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Leaf {
        pub page: u32,
        pub keys: Vec<i64>,
    }

    impl Tree {
        /// The most keys any leaf holds: a leaf with fewer has room for one
        /// more same-sized entry.
        pub fn capacity(&self) -> usize {
            self.leaves
                .iter()
                .map(|leaf| leaf.keys.len())
                .max()
                .unwrap_or(0)
        }

        pub fn leaf(&self, page: u32) -> Option<&Leaf> {
            self.leaves.iter().find(|leaf| leaf.page == page)
        }
    }

    struct Node {
        leaf: bool,
        index: bool,
        /// (left child, key); the child is 0 on a leaf.
        cells: Vec<(u32, i64)>,
        right: u32,
    }

    fn be16(bytes: &[u8], off: usize) -> usize {
        usize::from(u16::from_be_bytes([bytes[off], bytes[off + 1]]))
    }

    fn be32(bytes: &[u8], off: usize) -> u32 {
        u32::from_be_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
    }

    fn varint(bytes: &[u8], off: usize) -> (u64, usize) {
        let mut value = 0_u64;
        for i in 0..8 {
            let byte = bytes[off + i];
            value = (value << 7) | u64::from(byte & 0x7f);
            if byte & 0x80 == 0 {
                return (value, i + 1);
            }
        }
        ((value << 8) | u64::from(bytes[off + 8]), 9)
    }

    fn signed_be(bytes: &[u8]) -> i64 {
        let mut value: i64 = if bytes[0] & 0x80 == 0 { 0 } else { -1 };
        for &byte in bytes {
            value = (value << 8) | i64::from(byte);
        }
        value
    }

    /// The first field of the record at `off`, which must be an integer.
    fn first_record_int(page: &[u8], off: usize) -> i64 {
        let (header_len, used) = varint(page, off);
        let (serial, _) = varint(page, off + used);
        let body = off + header_len as usize;
        let len = match serial {
            8 => return 0,
            9 => return 1,
            1..=4 => serial as usize,
            5 => 6,
            6 => 8,
            other => panic!("index entry's first field has serial type {other}, not an integer"),
        };
        signed_be(&page[body..body + len])
    }

    impl Image {
        pub fn load(db: &Path) -> Self {
            let file = std::fs::read(db).unwrap_or_default();
            let mut wal_name = db.as_os_str().to_owned();
            wal_name.push("-wal");
            let wal = std::fs::read(PathBuf::from(wal_name)).unwrap_or_default();
            let page_size = if file.len() >= 100 {
                match be16(&file, 16) {
                    1 => 65_536,
                    size => size,
                }
            } else {
                assert!(
                    wal.len() >= 32,
                    "neither the database nor its WAL holds a header"
                );
                be32(&wal, 8) as usize
            };
            let mut pages = BTreeMap::new();
            for (number, chunk) in (1_u32..).zip(file.chunks_exact(page_size)) {
                pages.insert(number, chunk.to_vec());
            }
            if wal.len() >= 32 {
                let magic = be32(&wal, 0);
                assert!(
                    magic == WAL_MAGIC_LE || magic == WAL_MAGIC_BE,
                    "bad WAL magic {magic:#x}"
                );
                assert_eq!(be32(&wal, 8) as usize, page_size, "WAL page size");
                let salts = (be32(&wal, 16), be32(&wal, 20));
                let frame_len = 24 + page_size;
                let mut pending: Vec<(u32, Vec<u8>)> = Vec::new();
                let mut off = 32;
                while off + frame_len <= wal.len() {
                    if (be32(&wal, off + 8), be32(&wal, off + 12)) != salts {
                        break;
                    }
                    pending.push((be32(&wal, off), wal[off + 24..off + frame_len].to_vec()));
                    if be32(&wal, off + 4) != 0 {
                        pages.extend(std::mem::take(&mut pending));
                    }
                    off += frame_len;
                }
            }
            Self { page_size, pages }
        }

        fn page(&self, number: u32) -> &[u8] {
            self.pages
                .get(&number)
                .unwrap_or_else(|| panic!("page {number} is in neither the database nor its WAL"))
        }

        fn node(&self, number: u32) -> Node {
            let page = self.page(number);
            let hdr = if number == 1 { 100 } else { 0 };
            let (leaf, index) = match page[hdr] {
                0x0d => (true, false),
                0x05 => (false, false),
                0x0a => (true, true),
                0x02 => (false, true),
                other => panic!("page {number} is not a b-tree page (type {other:#04x})"),
            };
            let cell_count = be16(page, hdr + 3);
            let pointers = hdr + if leaf { 8 } else { 12 };
            let right = if leaf { 0 } else { be32(page, hdr + 8) };
            let cells = (0..cell_count)
                .map(|i| {
                    let mut off = be16(page, pointers + 2 * i);
                    let child = if leaf {
                        0
                    } else {
                        let child = be32(page, off);
                        off += 4;
                        child
                    };
                    let key = if index {
                        let (_, used) = varint(page, off);
                        first_record_int(page, off + used)
                    } else if leaf {
                        let (_, used) = varint(page, off);
                        varint(page, off + used).0 as i64
                    } else {
                        varint(page, off).0 as i64
                    };
                    (child, key)
                })
                .collect();
            Node {
                leaf,
                index,
                cells,
                right,
            }
        }

        pub fn tree(&self, root: u32) -> Tree {
            let mut tree = Tree {
                pages: BTreeSet::new(),
                leaves: Vec::new(),
            };
            self.walk(root, &mut tree);
            tree
        }

        fn walk(&self, number: u32, tree: &mut Tree) {
            assert!(tree.pages.insert(number), "page {number} reached twice");
            let node = self.node(number);
            if node.leaf {
                tree.leaves.push(Leaf {
                    page: number,
                    keys: node.cells.iter().map(|&(_, key)| key).collect(),
                });
                return;
            }
            for &(child, _) in &node.cells {
                self.walk(child, tree);
            }
            self.walk(node.right, tree);
        }

        /// The leaf an insert of `key` (a new rowid, or a new index entry
        /// whose first field is `key`) lands on.
        pub fn target_leaf(&self, root: u32, key: i64) -> u32 {
            let mut number = root;
            loop {
                let node = self.node(number);
                if node.leaf {
                    return number;
                }
                number = node
                    .cells
                    .iter()
                    .find(|&&(_, divider)| {
                        if node.index {
                            key < divider
                        } else {
                            key <= divider
                        }
                    })
                    .map_or(node.right, |&(child, _)| child);
            }
        }
    }
}

use page_map::{Image, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TreeKind {
    Table,
    Index,
}

impl TreeKind {
    const fn object(self) -> &'static str {
        match self {
            Self::Table => "t",
            Self::Index => "t_ks",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    /// R: `SELECT id FROM t WHERE id >= a` over the rightmost leaf; X appends
    /// until a quick split adds a new rightmost leaf; W appends into it.
    TableTail,
    /// R: `SELECT max(id) FROM t`; X and W as for `TableTail`.
    MaxRowid,
    /// R: a closed rowid range inside one leaf; X overflows that leaf with
    /// keys outside R's range; W inserts inside R's range.
    TableMid,
    /// R: a rowid point read that misses; X splits its leaf; W inserts it.
    PointMiss,
    /// R: a covering index range inside one index leaf; X overflows that leaf
    /// with keys outside R's range; W inserts inside R's range.
    IndexRange,
    /// R: a rowid range over two leaves; W inserts into the second.
    TableMultiLeaf,
    /// R: an ascending index range over two leaves; W inserts into the second.
    IndexMultiLeaf,
    /// R: `count(*)` of an index range over two leaves; W inserts into the
    /// second.
    IndexCountMultiLeaf,
}

impl Variant {
    const fn tree(self) -> TreeKind {
        match self {
            Self::TableTail
            | Self::MaxRowid
            | Self::TableMid
            | Self::PointMiss
            | Self::TableMultiLeaf => TreeKind::Table,
            Self::IndexRange | Self::IndexMultiLeaf | Self::IndexCountMultiLeaf => TreeKind::Index,
        }
    }
}

/// Where W's key must land for a run to have the shape under test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    /// After X, on a page that was not in the b-tree when R read.
    NewPage,
    /// On this leaf (no X), one R reached without seeking to it.
    Leaf(u32),
}

#[derive(Clone, Debug)]
struct Plan {
    label: String,
    tree: TreeKind,
    r_sql: String,
    x_keys: Vec<i64>,
    w_candidates: Vec<i64>,
    shape: Shape,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Order {
    /// W reads `u`, inserts and commits; then R updates `u` and commits.
    WCommitsFirst,
    /// W reads `u`; R updates `u` and commits; W inserts and commits.
    RCommitsBetween,
    /// R updates `u` and commits; W (begun before) reads `u`, inserts, commits.
    RCommitsFirst,
}

const ORDERS: [Order; 3] = [
    Order::WCommitsFirst,
    Order::RCommitsBetween,
    Order::RCommitsFirst,
];

struct Layout {
    /// The page size in the database header (reported, not asserted).
    header_page_size: usize,
    table: Tree,
    index: Option<Tree>,
}

impl Layout {
    fn tree(&self, kind: TreeKind) -> &Tree {
        match kind {
            TreeKind::Table => &self.table,
            TreeKind::Index => self.index.as_ref().expect("index layout"),
        }
    }
}

struct CaseReport {
    variant: Variant,
    plan: String,
    order: Order,
    cycle: bool,
    w_key: i64,
    w_leaf: u32,
    r_read: String,
    w_read: Option<i64>,
    r: Outcome,
    w: Outcome,
    r_cards: Vec<String>,
    w_cards: Vec<String>,
    x_cards: Vec<String>,
}

impl CaseReport {
    fn both_committed(&self) -> bool {
        self.r.committed() && self.w.committed()
    }
}

impl fmt::Display for CaseReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "bd-v9e8q {:?} [{}] {:?} cycle={} w_key={} w_leaf={} r_read={} w_read={:?} \
             R={} W={} R_cards={:?} W_cards={:?} X_cards={:?}",
            self.variant,
            self.plan,
            self.order,
            self.cycle,
            self.w_key,
            self.w_leaf,
            self.r_read,
            self.w_read,
            self.r,
            self.w,
            self.r_cards,
            self.w_cards,
            self.x_cards,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    Open,
    Committed,
    Refused(String),
}

impl Outcome {
    fn committed(&self) -> bool {
        matches!(self, Self::Committed)
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open => write!(f, "open"),
            Self::Committed => write!(f, "committed"),
            Self::Refused(why) => write!(f, "refused({why})"),
        }
    }
}

/// One `BEGIN CONCURRENT` transaction. A busy or busy-snapshot error ends it
/// as refused; any other error fails the test.
struct Txn<'a> {
    name: &'static str,
    conn: &'a Connection,
    outcome: Outcome,
}

impl<'a> Txn<'a> {
    async fn begin(name: &'static str, conn: &'a Connection) -> Self {
        conn.execute("BEGIN CONCURRENT;")
            .await
            .unwrap_or_else(|err| panic!("{name}: BEGIN CONCURRENT: {err}"));
        Self {
            name,
            conn,
            outcome: Outcome::Open,
        }
    }

    async fn step(&mut self, sql: &str) {
        if self.outcome != Outcome::Open {
            return;
        }
        if let Err(err) = self.conn.execute(sql).await {
            self.refuse(sql, &err).await;
        }
    }

    async fn read_int(&mut self, sql: &str) -> Option<i64> {
        if self.outcome != Outcome::Open {
            return None;
        }
        match self.conn.query(sql).await {
            Ok(rows) => rows.first().and_then(|row| int_value(row.values().first())),
            Err(err) => {
                self.refuse(sql, &err).await;
                None
            }
        }
    }

    async fn commit(&mut self) {
        if self.outcome != Outcome::Open {
            return;
        }
        match self.conn.execute("COMMIT;").await {
            Ok(_) => self.outcome = Outcome::Committed,
            Err(err) => self.refuse("COMMIT", &err).await,
        }
    }

    async fn rollback(&mut self) {
        if self.outcome == Outcome::Open {
            drop(self.conn.execute("ROLLBACK;").await);
            self.outcome = Outcome::Refused("rolled back by the test".to_owned());
        }
    }

    async fn refuse(&mut self, sql: &str, err: &FrankenError) {
        assert!(
            matches!(
                err,
                FrankenError::BusySnapshot { .. }
                    | FrankenError::Busy
                    | FrankenError::BusyRecovery
                    | FrankenError::DatabaseLocked { .. }
            ),
            "{}: `{sql}` failed with an error that is not a refusal: {err}",
            self.name
        );
        drop(self.conn.execute("ROLLBACK;").await);
        self.outcome = Outcome::Refused(format!("{sql}: {err}"));
    }
}

fn int_value(value: Option<&SqliteValue>) -> Option<i64> {
    match value {
        Some(SqliteValue::Integer(n)) => Some(*n),
        _ => None,
    }
}

fn setup_keys() -> BTreeSet<i64> {
    (1..=ROWS).map(|i| i * STEP).collect()
}

fn unused_between(lo: i64, hi: i64, used: &BTreeSet<i64>) -> Vec<i64> {
    ((lo + 1)..hi).filter(|key| !used.contains(key)).collect()
}

fn insert_sql(key: i64) -> String {
    format!(
        "INSERT INTO t (id, k, s, pad) VALUES ({key}, {key}, '{key:060}', zeroblob({PAD_BYTES}));"
    )
}

async fn open(path: &str) -> Connection {
    let conn = Connection::open(path)
        .await
        .unwrap_or_else(|err| panic!("open {path}: {err}"));
    conn.execute("PRAGMA busy_timeout = 0;")
        .await
        .expect("busy_timeout");
    conn
}

async fn exec(conn: &Connection, sql: &str) {
    conn.execute(sql)
        .await
        .unwrap_or_else(|err| panic!("`{sql}`: {err}"));
}

async fn scalar_int(conn: &Connection, sql: &str) -> i64 {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|err| panic!("`{sql}`: {err}"));
    int_value(rows.first().and_then(|row| row.values().first()))
        .unwrap_or_else(|| panic!("`{sql}` returned no integer"))
}

/// `u` holds the row W reads and R updates; `t` holds `ROWS` rows inserted
/// in a fixed shuffled order, so splits leave its leaves partly full.
async fn setup(path: &str, with_index: bool) {
    let conn = open(path).await;
    exec(&conn, &format!("PRAGMA page_size = {PAGE_SIZE};")).await;
    exec(&conn, "PRAGMA journal_mode = WAL;").await;
    exec(
        &conn,
        "CREATE TABLE u (id INTEGER PRIMARY KEY, v INTEGER NOT NULL);",
    )
    .await;
    exec(&conn, "INSERT INTO u (id, v) VALUES (1, 0);").await;
    exec(
        &conn,
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, s TEXT NOT NULL, \
         pad BLOB NOT NULL);",
    )
    .await;
    if with_index {
        exec(&conn, "CREATE INDEX t_ks ON t (k, s);").await;
    }
    exec(&conn, "BEGIN;").await;
    for i in 0..ROWS {
        exec(&conn, &insert_sql(((i * INSERT_STRIDE) % ROWS + 1) * STEP)).await;
    }
    exec(&conn, "COMMIT;").await;
    // `z` is written only by the unrelated-commit case; created last, its
    // root page follows every page of `t`.
    exec(&conn, "CREATE TABLE z (id INTEGER PRIMARY KEY);").await;
    assert_eq!(scalar_int(&conn, "PRAGMA page_size;").await, PAGE_SIZE);
    assert_eq!(scalar_int(&conn, "SELECT count(*) FROM t;").await, ROWS);
}

/// The plain two-transaction write skew, with or without an unrelated commit
/// X between R's BEGIN and W's BEGIN: R reads row `ROW_READ` of `t`, W reads
/// the `u` row and updates that row of `t`, R updates the `u` row. X inserts
/// into `z`, which neither reads. Returns R's and W's outcomes.
async fn unrelated_commit_case(order: Order, with_x: bool) -> (Outcome, Outcome) {
    const ROW_READ: i64 = 1_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = path_string(&dir.path().join("unrelated.db"));
    setup(&path, false).await;
    let r_conn = open(&path).await;
    let x_conn = open(&path).await;
    let w_conn = open(&path).await;

    let mut r = Txn::begin("R", &r_conn).await;
    let read = r
        .read_int(&format!("SELECT k FROM t WHERE id = {ROW_READ};"))
        .await;
    assert_eq!(read, Some(ROW_READ), "R reads the row W will update");
    if with_x {
        let mut x = Txn::begin("X", &x_conn).await;
        x.step("INSERT INTO z (id) VALUES (1);").await;
        x.commit().await;
        assert_eq!(x.outcome, Outcome::Committed, "X conflicts with nothing");
    }
    let mut w = Txn::begin("W", &w_conn).await;
    let w_write = format!("UPDATE t SET k = k + 1 WHERE id = {ROW_READ};");
    let w_read = match order {
        Order::WCommitsFirst => {
            let w_read = w.read_int(W_READ).await;
            w.step(&w_write).await;
            w.commit().await;
            r.step(R_WRITE).await;
            r.commit().await;
            w_read
        }
        Order::RCommitsBetween => {
            let w_read = w.read_int(W_READ).await;
            r.step(R_WRITE).await;
            r.commit().await;
            w.step(&w_write).await;
            w.commit().await;
            w_read
        }
        Order::RCommitsFirst => {
            r.step(R_WRITE).await;
            r.commit().await;
            let w_read = w.read_int(W_READ).await;
            w.step(&w_write).await;
            w.commit().await;
            w_read
        }
    };
    assert_eq!(
        w_read,
        Some(0),
        "W must read u before R's update is visible to it"
    );
    (r.outcome, w.outcome)
}

async fn root_page(conn: &Connection, kind: TreeKind) -> u32 {
    let sql = format!(
        "SELECT rootpage FROM sqlite_master WHERE name = '{}';",
        kind.object()
    );
    u32::try_from(scalar_int(conn, &sql).await).expect("root page fits u32")
}

fn path_string(path: &Path) -> String {
    path.to_str().expect("utf-8 temp path").to_owned()
}

async fn probe_layout(with_index: bool) -> Layout {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("layout.db");
    setup(&path_string(&path), with_index).await;
    let conn = open(&path_string(&path)).await;
    let image = Image::load(&path);
    let table = image.tree(root_page(&conn, TreeKind::Table).await);
    let index = if with_index {
        Some(image.tree(root_page(&conn, TreeKind::Index).await))
    } else {
        None
    };
    Layout {
        header_page_size: image.page_size,
        table,
        index,
    }
}

fn plans(variant: Variant, layout: &Layout) -> Vec<Plan> {
    let kind = variant.tree();
    let tree = layout.tree(kind);
    let cap = tree.capacity();
    let used = setup_keys();
    match variant {
        Variant::TableTail | Variant::MaxRowid => {
            let last = tree.leaves.last().expect("a leaf");
            let max = ROWS * STEP;
            let fill = cap.saturating_sub(last.keys.len());
            (1..=2 * cap)
                .map(|extra| {
                    let count = (fill + extra) as i64;
                    let r_sql = if variant == Variant::TableTail {
                        format!("SELECT id FROM t WHERE id >= {}", last.keys[0])
                    } else {
                        "SELECT max(id) FROM t".to_owned()
                    };
                    Plan {
                        label: format!("rightmost leaf {}, X appends {count}", last.page),
                        tree: kind,
                        r_sql,
                        x_keys: (1..=count).map(|i| max + i).collect(),
                        w_candidates: vec![max + count + 1],
                        shape: Shape::NewPage,
                    }
                })
                .collect()
        }
        Variant::TableMid | Variant::PointMiss | Variant::IndexRange => {
            let n = tree.leaves.len();
            assert!(
                n >= 3,
                "{variant:?}: the b-tree needs three leaves, has {n}"
            );
            // Middle leaves first, then the two edge leaves.
            let mut leaf_order: Vec<usize> = (1..n - 1).collect();
            leaf_order.extend([n - 1, 0]);
            let mut plans = Vec::new();
            for i in leaf_order {
                let leaf = &tree.leaves[i];
                let keys = &leaf.keys;
                let c = keys.len();
                if c < 3 {
                    continue;
                }
                for top in [true, false] {
                    let (a, b, x_lo, x_hi) = if top {
                        (keys[c - 2], keys[c - 1], keys[0], keys[c - 2])
                    } else {
                        (keys[0], keys[1], keys[1], keys[c - 1])
                    };
                    let x_keys: Vec<i64> = unused_between(x_lo, x_hi, &used)
                        .into_iter()
                        .take(2 * cap)
                        .collect();
                    if x_keys.len() <= cap {
                        continue;
                    }
                    let (r_sql, w_candidates) = match variant {
                        Variant::TableMid => (
                            format!("SELECT id FROM t WHERE id BETWEEN {a} AND {b}"),
                            unused_between(a, b, &used),
                        ),
                        Variant::PointMiss => {
                            let missing = a + STEP / 2;
                            (
                                format!("SELECT id FROM t WHERE id = {missing}"),
                                vec![missing],
                            )
                        }
                        _ => (
                            format!("SELECT k FROM t INDEXED BY t_ks WHERE k BETWEEN {a} AND {b}"),
                            unused_between(a, b, &used),
                        ),
                    };
                    plans.push(Plan {
                        label: format!(
                            "leaf {} (#{i} of {n}), R at its {}",
                            leaf.page,
                            if top { "top" } else { "bottom" }
                        ),
                        tree: kind,
                        r_sql,
                        x_keys,
                        w_candidates,
                        shape: Shape::NewPage,
                    });
                }
            }
            plans
        }
        Variant::TableMultiLeaf | Variant::IndexMultiLeaf | Variant::IndexCountMultiLeaf => {
            let mut plans = Vec::new();
            for pair in tree.leaves.windows(2) {
                let (first, second) = (&pair[0], &pair[1]);
                if first.keys.len() < 3 || second.keys.len() < 3 {
                    continue;
                }
                let a = first.keys[first.keys.len() - 2];
                let b = second.keys[1];
                // W's leaf is the one R steps into across the separator, not
                // the one it seeks to.
                let target = second;
                let w_candidates = unused_between(second.keys[0], b, &used);
                if target.keys.len() >= cap {
                    continue;
                }
                let r_sql = match variant {
                    Variant::TableMultiLeaf => {
                        format!("SELECT id FROM t WHERE id BETWEEN {a} AND {b}")
                    }
                    Variant::IndexMultiLeaf => {
                        format!("SELECT k FROM t INDEXED BY t_ks WHERE k BETWEEN {a} AND {b}")
                    }
                    _ => format!(
                        "SELECT count(*) FROM t INDEXED BY t_ks WHERE k BETWEEN {a} AND {b}"
                    ),
                };
                plans.push(Plan {
                    label: format!(
                        "R over leaves {} and {}, W into {}",
                        first.page, second.page, target.page
                    ),
                    tree: kind,
                    r_sql,
                    x_keys: Vec::new(),
                    w_candidates,
                    shape: Shape::Leaf(target.page),
                });
            }
            plans
        }
    }
}

/// W's key and its leaf, if a candidate has the plan's shape: it routes to a
/// page that did not exist when R read (or to the planned leaf) with room for
/// one more entry.
fn pick_w_key(plan: &Plan, image: &Image, root: u32, pre: &Tree) -> Option<(i64, u32)> {
    let post = image.tree(root);
    let cap = pre.capacity();
    plan.w_candidates.iter().find_map(|&key| {
        let leaf = image.target_leaf(root, key);
        let fits = match plan.shape {
            Shape::NewPage => !pre.pages.contains(&leaf),
            Shape::Leaf(page) => leaf == page,
        };
        let has_room = post.leaf(leaf).is_some_and(|l| l.keys.len() < cap);
        (fits && has_room).then_some((key, leaf))
    })
}

/// Runs one schedule on a fresh database. `None` when the plan does not give
/// the shape (X's split put W's key somewhere R read, or left no room).
async fn run_case(
    variant: Variant,
    plan: &Plan,
    layout: &Layout,
    order: Order,
    cycle: bool,
) -> Option<CaseReport> {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("v9e8q.db");
    let path_str = path_string(&path);
    setup(&path_str, plan.tree == TreeKind::Index).await;

    let r_conn = open(&path_str).await;
    let x_conn = open(&path_str).await;
    let w_conn = open(&path_str).await;
    let root = root_page(&r_conn, plan.tree).await;
    if plan.tree == TreeKind::Index {
        let plan_rows = r_conn
            .query(&format!("EXPLAIN QUERY PLAN {}", plan.r_sql))
            .await
            .expect("EXPLAIN QUERY PLAN of R's read");
        let detail: Vec<String> = plan_rows
            .iter()
            .filter_map(|row| match row.values().last() {
                Some(SqliteValue::Text(text)) => Some(text.to_string()),
                _ => None,
            })
            .collect();
        assert!(
            detail
                .iter()
                .any(|line| line.contains("COVERING INDEX t_ks")),
            "R's read must be a covering scan of t_ks: {detail:?}"
        );
    }
    let pre = Image::load(&path).tree(root);
    assert_eq!(
        &pre,
        layout.tree(plan.tree),
        "setup is not deterministic: the planned layout differs"
    );

    let mut r = Txn::begin("R", &r_conn).await;
    let r_rows = r_conn
        .query(&plan.r_sql)
        .await
        .unwrap_or_else(|err| panic!("R's read `{}`: {err}", plan.r_sql));
    let r_read = format!(
        "{:?}",
        r_rows
            .iter()
            .map(|row| int_value(row.values().first()))
            .collect::<Vec<_>>()
    );

    if !plan.x_keys.is_empty() {
        let mut x = Txn::begin("X", &x_conn).await;
        for &key in &plan.x_keys {
            x.step(&insert_sql(key)).await;
        }
        x.commit().await;
        assert_eq!(
            x.outcome,
            Outcome::Committed,
            "X (the splitter) must commit: it conflicts with nothing"
        );
    }

    let image = Image::load(&path);
    let Some((w_key, w_leaf)) = pick_w_key(plan, &image, root, &pre) else {
        r.rollback().await;
        return None;
    };

    let mut w = Txn::begin("W", &w_conn).await;
    let w_insert = insert_sql(w_key);
    let mut w_read = None;
    match order {
        Order::WCommitsFirst => {
            if cycle {
                w_read = w.read_int(W_READ).await;
            }
            w.step(&w_insert).await;
            w.commit().await;
            r.step(R_WRITE).await;
            r.commit().await;
        }
        Order::RCommitsBetween => {
            if cycle {
                w_read = w.read_int(W_READ).await;
            }
            r.step(R_WRITE).await;
            r.commit().await;
            w.step(&w_insert).await;
            w.commit().await;
        }
        Order::RCommitsFirst => {
            r.step(R_WRITE).await;
            r.commit().await;
            if cycle {
                w_read = w.read_int(W_READ).await;
            }
            w.step(&w_insert).await;
            w.commit().await;
        }
    }
    if cycle {
        assert_eq!(
            w_read,
            Some(0),
            "{variant:?} {order:?}: W must read u before R's update is visible to it"
        );
    }

    let cards = |conn: &Connection| -> Vec<String> {
        conn.ssi_decisions_snapshot()
            .iter()
            .map(|card| {
                format!(
                    "{:?}:{} txn={:?} snapshot={:?} commit={:?} peers={:?} conflict_pages={:?} \
                     reads={:?} writes={:?}",
                    card.decision_type,
                    card.rationale,
                    card.txn,
                    card.snapshot_seq,
                    card.commit_seq,
                    card.conflicting_txns,
                    card.conflict_pages,
                    card.read_set_summary.top_k_pages,
                    card.write_set,
                )
            })
            .collect()
    };
    Some(CaseReport {
        variant,
        plan: plan.label.clone(),
        order,
        cycle,
        w_key,
        w_leaf,
        r_read,
        w_read,
        r: r.outcome.clone(),
        w: w.outcome.clone(),
        r_cards: cards(&r_conn),
        w_cards: cards(&w_conn),
        x_cards: cards(&x_conn),
    })
}

async fn keeper(variant: Variant) {
    let layout = probe_layout(variant.tree() == TreeKind::Index).await;
    let tree = layout.tree(variant.tree());
    eprintln!(
        "bd-v9e8q {variant:?}: header page size {}, {} pages, {} leaves, capacity {}, \
         leaves {:?}",
        layout.header_page_size,
        tree.pages.len(),
        tree.leaves.len(),
        tree.capacity(),
        tree.leaves
            .iter()
            .map(|leaf| (leaf.page, leaf.keys.clone()))
            .collect::<Vec<_>>()
    );
    let mut chosen = None;
    for plan in plans(variant, &layout) {
        if let Some(report) = run_case(variant, &plan, &layout, ORDERS[0], true).await {
            chosen = Some((plan, report));
            break;
        }
        eprintln!(
            "bd-v9e8q {variant:?}: plan `{}` does not give the shape",
            plan.label
        );
    }
    let (plan, first) =
        chosen.unwrap_or_else(|| panic!("{variant:?}: no plan gives the shape under test"));
    let mut reports = vec![first];
    for order in ORDERS {
        for cycle in [true, false] {
            if order == ORDERS[0] && cycle {
                continue;
            }
            let report = run_case(variant, &plan, &layout, order, cycle)
                .await
                .unwrap_or_else(|| {
                    panic!(
                        "{variant:?} {order:?}: plan `{}` lost its shape on a rerun",
                        plan.label
                    )
                });
            reports.push(report);
        }
    }
    for report in &reports {
        eprintln!("{report}");
    }
    let anomalies: Vec<String> = reports
        .iter()
        .filter(|report| report.cycle && report.both_committed())
        .map(ToString::to_string)
        .collect();
    let control_refusals: Vec<String> = reports
        .iter()
        .filter(|report| !report.cycle && !report.both_committed())
        .map(ToString::to_string)
        .collect();
    assert!(
        anomalies.is_empty(),
        "{variant:?}: write skew committed (R and W both committed with an rw cycle):\n{}",
        anomalies.join("\n")
    );
    assert!(
        control_refusals.is_empty(),
        "{variant:?}: the no-cycle control refused a transaction, so a refusal above may \
         not come from the cycle:\n{}",
        control_refusals.join("\n")
    );
}

/// The split is not what hid the cycle on main: any commit between R's BEGIN
/// and W's BEGIN did, because R's prepare treated a peer that began after it
/// as not concurrent. Without X the same skew must be refused too (control:
/// the plain case was already refused before the fix).
#[test]
fn bd_v9e8q_write_skew_is_refused_when_an_unrelated_commit_precedes_the_peer() {
    asupersync::test_utils::run_test(|| async {
        let mut committed_both = Vec::new();
        for with_x in [false, true] {
            for order in ORDERS {
                let (r, w) = unrelated_commit_case(order, with_x).await;
                eprintln!("bd-v9e8q unrelated commit with_x={with_x} {order:?}: R={r} W={w}");
                if r.committed() && w.committed() {
                    committed_both.push(format!("with_x={with_x} {order:?}"));
                }
            }
        }
        assert!(
            committed_both.is_empty(),
            "write skew committed (R and W both committed with an rw cycle): {committed_both:?}"
        );
    });
}

#[test]
fn bd_v9e8q_rowid_range_split_after_snapshot_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::TableMid));
}

#[test]
fn bd_v9e8q_rowid_tail_range_split_after_snapshot_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::TableTail));
}

#[test]
fn bd_v9e8q_max_rowid_split_after_snapshot_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::MaxRowid));
}

#[test]
fn bd_v9e8q_rowid_point_miss_split_after_snapshot_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::PointMiss));
}

#[test]
fn bd_v9e8q_index_range_split_after_snapshot_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::IndexRange));
}

#[test]
fn bd_v9e8q_rowid_range_across_leaves_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::TableMultiLeaf));
}

#[test]
fn bd_v9e8q_index_range_across_leaves_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::IndexMultiLeaf));
}

#[test]
fn bd_v9e8q_index_range_count_across_leaves_refuses_write_skew() {
    asupersync::test_utils::run_test(|| keeper(Variant::IndexCountMultiLeaf));
}
