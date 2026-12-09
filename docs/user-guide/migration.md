# Upgrading Legacy Databases

> This page covers on-disk *format* upgrades. For application schema migrations
> (`decentdb migrate create/apply/status/verify`), see
> [Application Migrations](app-migrations.md). The legacy format helper is
> available as `decentdb migrate format --source ... --dest ...`; direct
> `decentdb-migrate` usage is unchanged.

As DecentDB evolves, the on-disk file format occasionally changes to support new features, optimizations, and durability enhancements. DecentDB prioritizes a lean, fast engine and therefore does not bundle legacy file parsers into the core database engine or the primary `decentdb` CLI.

If you attempt to open an older database file (for example, a database created by a version 1.x Nim-era release) with a modern version of DecentDB, you will receive an `UnsupportedFormatVersion` error.

To upgrade your data to the current format, you must use the official standalone migration tool: **`decentdb-migrate`**.

## Installing `decentdb-migrate`

The migration tool is shipped alongside the primary DecentDB releases. If you are building from source, you can build it from the repository root:

```bash
cargo build --release -p decentdb-migrate
```

The compiled executable will be located at `target/release/decentdb-migrate`.

## How to Migrate a Database

The migration tool operates safely by strictly reading from your old database and writing to a *new* file. It will never overwrite or destroy your original data in place.

### Basic Usage

To upgrade a database, run the tool providing the path to your old database (`--source`) and the path where you want the new database to be created (`--dest`).

```bash
decentdb-migrate --source /path/to/legacy_database.ddb --dest /path/to/new_database.ddb
```

### Example

Suppose you have an old version 3 database named `musicbrainz.ddb`. 

1. **Verify the mismatch (Optional):**
   If you try to run the standard CLI on it, you will see a message like this:
   ```bash
   decentdb info --db musicbrainz.ddb
   # Error: Database is in legacy format version 3. To upgrade it to the current format version 16, please use the standalone migration tool...
   ```

2. **Run the migration:**
   ```bash
   decentdb-migrate --source musicbrainz.ddb --dest musicbrainz_upgraded.ddb
   ```
   
   *Output:*
   ```text
   Migrating database from format version 3 to 16...
   Detected Nim-era Version 3 format.
   Extracting schema...
   Migrating table 'artists'... [10,000 rows]
   Migrating table 'albums'... [50,000 rows]
   Migration complete! Your upgraded database is ready at: musicbrainz_upgraded.ddb
   ```

3. **Verify and Replace:**
   You can now verify the new file using the standard CLI:
   ```bash
   decentdb info --db musicbrainz_upgraded.ddb
   ```
   Once you are satisfied that the data has migrated successfully, you can swap the files:
   ```bash
   mv musicbrainz_upgraded.ddb musicbrainz.ddb
   ```

## Supported Legacy Formats

`decentdb-migrate` supports **format 3** (final Nim-era) plus Rust-era formats
**8 through 15**. The current format is **16**. Recent parser steps include:

- format 14 → 15: JSONB column type tag;
- format 15 → 16: VECTOR column type tag.

Both are header-version patches because earlier payloads never contain those
types; WAL sidecars are carried forward.

If you encounter an even older format version that is unsupported, please open an issue on the DecentDB GitHub repository.

## Encrypted (TDE) databases

TDE-encrypted databases are migrated logically: open the source with the key
and write the destination through `save_as`, which re-encrypts with the current
TDE v2 format.

```bash
decentdb-migrate --source legacy-secure.ddb --dest secure-v2.ddb \
  --tde-key-hex "$DDB_KEY_HEX"

# Equivalent CLI path:
decentdb save-as --db legacy-secure.ddb --output secure-v2.ddb \
  --key-hex "$DDB_KEY_HEX"
```

v1 (`DDBTDE1`) files remain readable; v2 adds authenticated blocks, file-bound
AAD, random file nonces, HKDF, and optional Argon2id passphrases. See the
security guide and ADR 0228.
