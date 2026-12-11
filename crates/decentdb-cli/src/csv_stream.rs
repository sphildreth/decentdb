//! Streaming delimited-record parser used by import/bulk-load.
//!
//! The parser scans through [`BufRead::fill_buf`] slices instead of pulling one
//! byte at a time. Raw (unquoted) fields borrow the parser's reusable record
//! buffer; only fields that actually contain CSV quotes are unescaped into an
//! owned buffer. That keeps the common bulk-load path allocation-free per
//! field.

use std::borrow::Cow;
use std::io::BufRead;

use anyhow::{Result, anyhow};

/// Options that control record framing and field quotedness.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadOptions {
    /// Byte that separates fields.
    pub delimiter: u8,
    /// When true the first non-empty record is returned as the header and is
    /// not passed to the record callback.
    pub has_header: bool,
    /// Enable CSV-style double-quote quoting. PostgreSQL `COPY` text input is
    /// raw: quotes are ordinary bytes and only tab characters separate fields.
    pub quoting: bool,
}

impl ReadOptions {
    #[cfg(test)]
    pub fn csv(delimiter: u8) -> Self {
        Self {
            delimiter,
            has_header: true,
            quoting: true,
        }
    }
}

/// A parsed field.
///
/// Unquoted fields are borrowed slices of the parser's record buffer. Quoted
/// fields own the unescaped bytes because their content cannot be represented
/// as a single contiguous slice of the raw record.
pub type Field<'a> = Cow<'a, [u8]>;

/// Reads every record from `reader`, invoking `on_record` for each non-empty
/// data record.
///
/// The first record is returned as the header when [`ReadOptions::has_header`]
/// is set; otherwise the header is `None` and text fields are passed through
/// verbatim. Blank records are skipped (matching the previous CSV behavior).
pub fn read_records<R, F>(
    mut reader: R,
    options: ReadOptions,
    mut on_record: F,
) -> Result<Option<Vec<String>>>
where
    R: BufRead,
    F: FnMut(&[String], &[Field<'_>]) -> Result<()>,
{
    let mut state = RecordState::default();

    // Consume a UTF-8 BOM if present. Reading the prefix explicitly also makes
    // BOM detection correct when the underlying reader returns very small
    // chunks (for example a one-byte BufReader).
    let mut prefix = Vec::with_capacity(3);
    while prefix.len() < 3 {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            break;
        }
        let take = (3 - prefix.len()).min(buffer.len());
        prefix.extend_from_slice(&buffer[..take]);
        reader.consume(take);
        if prefix[0] != 0xEF {
            break;
        }
    }
    if prefix == [0xEF, 0xBB, 0xBF] {
        prefix.clear();
    }
    if !prefix.is_empty() {
        scan_buffer(&mut state, &prefix, options, &mut on_record)?;
    }

    loop {
        let buffer = reader.fill_buf()?;
        if buffer.is_empty() {
            break;
        }
        let consumed = scan_buffer(&mut state, buffer, options, &mut on_record)?;
        reader.consume(consumed);
        if consumed == 0 {
            // Defensive: a non-empty slice always makes progress above.
            break;
        }
    }

    if state.pending_quote {
        // A quote at EOF closes the quoted field.
        state.pending_quote = false;
        state.in_quotes = false;
    }
    if !state.record.is_empty() {
        finish_record(&mut state, options, &mut on_record)?;
    }

    if options.has_header && state.header.is_none() {
        return Err(anyhow!("CSV input is empty"));
    }
    Ok(state.header)
}

#[derive(Default)]
struct RecordState {
    record: Vec<u8>,
    in_quotes: bool,
    /// The previous byte was a quote whose escaped/close meaning depends on
    /// the next byte, which is not in the current buffer yet.
    pending_quote: bool,
    /// A `\r` ended the previous record at a buffer boundary; skip a leading
    /// `\n` from the next buffer so CRLF is treated as one terminator.
    skip_lf: bool,
    header: Option<Vec<String>>,
}

fn scan_buffer<F>(
    state: &mut RecordState,
    buffer: &[u8],
    options: ReadOptions,
    on_record: &mut F,
) -> Result<usize>
where
    F: FnMut(&[String], &[Field<'_>]) -> Result<()>,
{
    let mut index = 0usize;
    while index < buffer.len() {
        if state.skip_lf {
            state.skip_lf = false;
            if buffer[index] == b'\n' {
                index += 1;
                continue;
            }
        }

        let byte = buffer[index];
        if state.pending_quote {
            state.pending_quote = false;
            if state.in_quotes && byte == b'"' {
                // The quote at the end of the previous buffer was the first
                // half of an escaped double quote.
                state.record.push(b'"');
                index += 1;
                continue;
            }
            // The previous quote closed the field; process this byte normally.
            state.in_quotes = false;
        }

        if state.in_quotes {
            if byte == b'"' {
                if index + 1 < buffer.len() {
                    if buffer[index + 1] == b'"' {
                        state.record.extend_from_slice(b"\"\"");
                        index += 2;
                    } else {
                        state.record.push(b'"');
                        state.in_quotes = false;
                        index += 1;
                    }
                } else {
                    state.record.push(b'"');
                    state.pending_quote = true;
                    index += 1;
                }
            } else {
                state.record.push(byte);
                index += 1;
            }
            continue;
        }

        if options.quoting && byte == b'"' {
            state.record.push(b'"');
            state.in_quotes = true;
            index += 1;
            continue;
        }
        if byte == options.delimiter {
            state.record.push(byte);
            index += 1;
            continue;
        }
        if byte == b'\n' {
            index += 1;
            finish_record(state, options, on_record)?;
            continue;
        }
        if byte == b'\r' {
            index += 1;
            if index < buffer.len() {
                if buffer[index] == b'\n' {
                    index += 1;
                }
            } else {
                state.skip_lf = true;
            }
            finish_record(state, options, on_record)?;
            continue;
        }
        state.record.push(byte);
        index += 1;
    }
    Ok(index)
}

fn finish_record<F>(state: &mut RecordState, options: ReadOptions, on_record: &mut F) -> Result<()>
where
    F: FnMut(&[String], &[Field<'_>]) -> Result<()>,
{
    let fields = parse_fields(&state.record, options);
    let blank = fields.len() == 1 && fields[0].is_empty();
    if !blank {
        if options.has_header && state.header.is_none() {
            let header = fields
                .iter()
                .map(|field| {
                    let text = std::str::from_utf8(field.as_ref()).map_err(|error| {
                        anyhow!("CSV header is not valid UTF-8: {error}: {:?}", field)
                    })?;
                    Ok(text.trim().to_string())
                })
                .collect::<Result<Vec<_>>>()?;
            state.header = Some(header);
        } else {
            let header = state.header.as_deref().unwrap_or(&[]);
            on_record(header, &fields)?;
        }
    }
    state.record.clear();
    Ok(())
}

fn parse_fields(record: &[u8], options: ReadOptions) -> Vec<Field<'_>> {
    if !options.quoting {
        return record
            .split(|byte| *byte == options.delimiter)
            .map(Cow::Borrowed)
            .collect();
    }

    let mut fields = Vec::new();
    let mut index = 0usize;
    loop {
        let start = index;
        let mut owned: Option<Vec<u8>> = None;
        let mut in_quotes = false;
        while index < record.len() {
            let byte = record[index];
            if byte == b'"' {
                if owned.is_none() {
                    owned = Some(record[start..index].to_vec());
                }
                let out = owned.as_mut().expect("initialized above");
                index += 1;
                if in_quotes {
                    if index < record.len() && record[index] == b'"' {
                        out.push(b'"');
                        index += 1;
                    } else {
                        in_quotes = false;
                    }
                } else {
                    in_quotes = true;
                }
            } else if byte == options.delimiter && !in_quotes {
                break;
            } else {
                if let Some(out) = owned.as_mut() {
                    out.push(byte);
                }
                index += 1;
            }
        }
        let field = match owned {
            Some(value) => Cow::Owned(value),
            None => Cow::Borrowed(&record[start..index]),
        };
        fields.push(field);
        if index >= record.len() {
            break;
        }
        index += 1;
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::{ReadOptions, read_records};
    use std::io::{BufReader, Cursor};

    fn collect(
        input: &[u8],
        options: ReadOptions,
        buffer_capacity: usize,
    ) -> (Option<Vec<String>>, Vec<Vec<String>>) {
        let reader = BufReader::with_capacity(buffer_capacity, Cursor::new(input));
        let mut rows = Vec::new();
        let header = read_records(reader, options, |_header, fields| {
            rows.push(
                fields
                    .iter()
                    .map(|field| {
                        String::from_utf8(field.to_vec()).expect("field must be valid UTF-8")
                    })
                    .collect(),
            );
            Ok(())
        })
        .unwrap();
        (header, rows)
    }

    #[test]
    fn parses_quotes_embedded_newlines_bom_and_crlf() {
        let input = b"\xEF\xBB\xBFid,name,note\r\n1,\"Ada, A.\",\"line1\nline2\"\r\n2,Bob,\"say \"\"hi\"\"\"\r\n";
        let (header, rows) = collect(input, ReadOptions::csv(b','), 8);
        assert_eq!(
            header,
            Some(vec!["id".into(), "name".into(), "note".into()])
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], vec!["1", "Ada, A.", "line1\nline2"]);
        assert_eq!(rows[1], vec!["2", "Bob", "say \"hi\""]);
    }

    #[test]
    fn supports_custom_delimiter_and_blank_lines() {
        let input = b"a;b\n1;2\n\n3;4\n";
        let (header, rows) = collect(input, ReadOptions::csv(b';'), 4);
        assert_eq!(header, Some(vec!["a".into(), "b".into()]));
        assert_eq!(rows, vec![vec!["1", "2"], vec!["3", "4"]]);
    }

    #[test]
    fn headerless_mode_treats_first_record_as_data() {
        let input = b"1,Ada\n2,Grace\n";
        let options = ReadOptions {
            delimiter: b',',
            has_header: false,
            quoting: true,
        };
        let (header, rows) = collect(input, options, 16);
        assert_eq!(header, None);
        assert_eq!(rows, vec![vec!["1", "Ada"], vec!["2", "Grace"]]);
    }

    #[test]
    fn raw_mode_keeps_quotes_and_escape_sequences_literal() {
        let input = b"1\t\"quoted\"\t\\N\n";
        let options = ReadOptions {
            delimiter: b'\t',
            has_header: false,
            quoting: false,
        };
        let (header, rows) = collect(input, options, 16);
        assert_eq!(header, None);
        assert_eq!(rows, vec![vec!["1", "\"quoted\"", "\\N"]]);
    }

    #[test]
    fn tiny_buffers_keep_utf8_quotes_and_crlf_intact() {
        let input = "id,note\r\n1,\"héllo\r\nwörld\"\r\n".as_bytes();
        for capacity in [1, 2, 3, 5, 64] {
            let (header, rows) = collect(input, ReadOptions::csv(b','), capacity);
            assert_eq!(header, Some(vec!["id".into(), "note".into()]));
            assert_eq!(rows, vec![vec!["1", "héllo\r\nwörld"]]);
        }
    }

    #[test]
    fn final_record_without_trailing_newline_is_emitted() {
        let input = b"a,b\n1,2";
        let (header, rows) = collect(input, ReadOptions::csv(b','), 3);
        assert_eq!(header, Some(vec!["a".into(), "b".into()]));
        assert_eq!(rows, vec![vec!["1", "2"]]);
    }

    #[test]
    fn trailing_delimiter_yields_trailing_empty_field() {
        let input = b"a,b\n1,\n";
        let options = ReadOptions {
            delimiter: b',',
            has_header: false,
            quoting: true,
        };
        let (_header, rows) = collect(input, options, 8);
        assert_eq!(rows, vec![vec!["a", "b"], vec!["1", ""]]);
    }
}
