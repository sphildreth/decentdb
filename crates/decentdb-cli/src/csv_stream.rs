//! Streaming CSV parser used by import/bulk-load.

use std::io::BufRead;

use anyhow::{Result, anyhow};

/// Reads the header and every record from `reader`, invoking `on_record` for
/// each non-empty row. The file is processed incrementally; no full-file buffer
/// is retained.
pub fn read_csv<R, F>(reader: R, delimiter: u8, mut on_record: F) -> Result<Vec<String>>
where
    R: BufRead,
    F: FnMut(&[String], &[String]) -> Result<()>,
{
    let mut bytes = reader.bytes().peekable();
    let mut fields: Vec<Vec<u8>> = Vec::new();
    let mut field = Vec::new();
    let mut in_quotes = false;
    let mut header: Option<Vec<String>> = None;
    let mut at_start = true;

    while let Some(byte) = bytes.next() {
        let byte = byte?;
        if at_start {
            at_start = false;
            if byte == 0xEF
                && bytes
                    .peek()
                    .is_some_and(|next| next.as_ref().is_ok_and(|b| *b == 0xBB))
            {
                let _ = bytes.next();
                if bytes
                    .peek()
                    .is_some_and(|next| next.as_ref().is_ok_and(|b| *b == 0xBF))
                {
                    let _ = bytes.next();
                }
                continue;
            }
        }
        if in_quotes {
            match byte {
                b'"' => {
                    if bytes
                        .peek()
                        .is_some_and(|next| next.as_ref().is_ok_and(|b| *b == b'"'))
                    {
                        let _ = bytes.next();
                        field.push(b'"');
                    } else {
                        in_quotes = false;
                    }
                }
                other => field.push(other),
            }
            continue;
        }
        match byte {
            b'"' => in_quotes = true,
            b if b == delimiter => {
                fields.push(std::mem::take(&mut field));
            }
            b'\n' => end_record(&mut fields, &mut field, &mut header, &mut on_record)?,
            b'\r' => {
                if bytes
                    .peek()
                    .is_some_and(|next| next.as_ref().is_ok_and(|b| *b == b'\n'))
                {
                    let _ = bytes.next();
                }
                end_record(&mut fields, &mut field, &mut header, &mut on_record)?;
            }
            other => field.push(other),
        }
    }
    if !field.is_empty() || !fields.is_empty() {
        end_record(&mut fields, &mut field, &mut header, &mut on_record)?;
    }
    header.ok_or_else(|| anyhow!("CSV input is empty"))
}

fn end_record<F>(
    fields: &mut Vec<Vec<u8>>,
    field: &mut Vec<u8>,
    header: &mut Option<Vec<String>>,
    on_record: &mut F,
) -> Result<()>
where
    F: FnMut(&[String], &[String]) -> Result<()>,
{
    fields.push(std::mem::take(field));
    if fields.len() == 1 && fields[0].is_empty() {
        fields.clear();
        return Ok(());
    }
    let record = fields
        .drain(..)
        .map(|value| {
            String::from_utf8(value.clone())
                .map(|value| value.trim().to_string())
                .map_err(|error| anyhow!("CSV field is not valid UTF-8: {error}: {:?}", value))
        })
        .collect::<Result<Vec<_>>>()?;
    if header.is_none() {
        *header = Some(record);
    } else {
        let header_ref = header.as_ref().expect("header set above");
        on_record(header_ref, &record)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::read_csv;
    use std::io::Cursor;

    #[test]
    fn parses_quotes_embedded_newlines_bom_and_crlf() {
        let input = b"\xEF\xBB\xBFid,name,note\r\n1,\"Ada, A.\",\"line1\nline2\"\r\n2,Bob,\"say \"\"hi\"\"\"\r\n";
        let mut rows = Vec::new();
        let header = read_csv(Cursor::new(input), b',', |_header, record| {
            rows.push(record.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(header, vec!["id", "name", "note"]);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0], vec!["1", "Ada, A.", "line1\nline2"]);
        assert_eq!(rows[1], vec!["2", "Bob", "say \"hi\""]);
    }

    #[test]
    fn supports_custom_delimiter_and_blank_lines() {
        let input = b"a;b\n1;2\n\n3;4\n";
        let mut rows = Vec::new();
        let header = read_csv(Cursor::new(input), b';', |_header, record| {
            rows.push(record.to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(header, vec!["a", "b"]);
        assert_eq!(rows, vec![vec!["1", "2"], vec!["3", "4"]]);
    }
}
