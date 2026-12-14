//! Online-safe schema-change classification for the CLI/migration workflow.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SchemaTier {
    MetadataOnly,
    OnlineReaders,
    Exclusive,
}

impl SchemaTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MetadataOnly => "metadata_only",
            Self::OnlineReaders => "online_readers",
            Self::Exclusive => "exclusive",
        }
    }

    pub fn blocks_writer(self) -> bool {
        !matches!(self, Self::MetadataOnly)
    }
}

pub fn classify_statement(sql: &str) -> SchemaTier {
    let lower = sql.trim_start().to_ascii_lowercase();
    if lower.starts_with("create index")
        || lower.starts_with("create unique index")
        || lower.starts_with("reindex")
        || lower.starts_with("drop index")
    {
        return SchemaTier::OnlineReaders;
    }
    if lower.starts_with("alter table") {
        if lower.contains(" add column") {
            return SchemaTier::MetadataOnly;
        }
        return SchemaTier::Exclusive;
    }
    if lower.starts_with("drop table")
        || lower.starts_with("truncate")
        || lower.starts_with("alter index")
    {
        return SchemaTier::Exclusive;
    }
    if lower.starts_with("create table") && lower.contains(" as select") {
        return SchemaTier::Exclusive;
    }
    if lower.starts_with("create table")
        || lower.starts_with("create view")
        || lower.starts_with("create trigger")
        || lower.starts_with("drop view")
        || lower.starts_with("drop trigger")
    {
        return SchemaTier::MetadataOnly;
    }
    SchemaTier::Exclusive
}
