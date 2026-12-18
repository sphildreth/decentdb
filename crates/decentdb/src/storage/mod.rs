//! Fixed-page storage primitives and bootstrap helpers.

pub(crate) mod cache;
pub(crate) mod checksum;
pub(crate) mod freelist;
pub(crate) mod header;
pub(crate) mod page;
pub(crate) mod pager;

pub use header::DB_FORMAT_VERSION;
pub(crate) use header::{
    DatabaseHeader, read_database_header_vfs, read_database_header_vfs_loose,
    repair_empty_database_id_vfs, write_database_bootstrap_vfs,
};
pub(crate) use pager::{PagerHandle, WeakPagerHandle};
