from decentdb.observability import child_traceparent, create_traceparent, parse_traceparent


def test_traceparent_round_trip():
    value = create_traceparent()
    parsed = parse_traceparent(value)
    assert parsed is not None
    assert parsed["traceparent"] == value
    child = child_traceparent(value)
    assert child is not None
    child_parsed = parse_traceparent(child)
    assert child_parsed["trace_id"] == parsed["trace_id"]
    assert child_parsed["span_id"] != parsed["span_id"]


def test_invalid_traceparent_is_none():
    assert parse_traceparent("") is None
    assert parse_traceparent("00-" + "0" * 32 + "-" + "1" * 16 + "-01") is None
    assert parse_traceparent("01-" + "1" * 32 + "-" + "1" * 16 + "-01") is None
