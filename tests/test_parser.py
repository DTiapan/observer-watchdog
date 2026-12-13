import pytest

from app.parser import ParseError, parse_line, parse_lines, parse_timestamp


def test_json_line():
    r = parse_line('{"timestamp":"2026-12-13T08:00:00Z","service":"payments","level":"error",'
                   '"status":500,"latency_ms":812,"message":"DB timeout"}')
    assert r.service == "payments" and r.level == "ERROR" and r.is_error
    assert r.status == 500 and r.latency_ms == 812 and r.fmt == "json"
    assert r.ts == parse_timestamp("2026-12-13T08:00:00+00:00")


def test_json_alternate_keys_and_epoch_millis():
    r = parse_line('{"ts": 1797148800000, "app": "auth", "severity": "warn", "msg": "slow", "duration": 0.25}')
    assert r.ts == 1797148800.0 and r.service == "auth" and r.level == "WARNING"
    assert r.latency_ms == pytest.approx(250.0) and not r.is_error


def test_plain_text_line_strips_key_values_from_message():
    r = parse_line("2026-12-13T08:00:01.123Z ERROR [auth] token validation failed status=500 latency_ms=731.5")
    assert r.service == "auth" and r.is_error and r.status == 500 and r.latency_ms == 731.5
    assert r.message == "token validation failed"


def test_nginx_combined_log_with_request_time():
    r = parse_line('10.0.0.1 - - [13/Dec/2026:08:00:00 +0000] "GET /api HTTP/1.1" 502 512 "-" "curl/8" 0.734',
                   default_service="api-gateway")
    assert r.service == "api-gateway" and r.status == 502 and r.is_error
    assert r.latency_ms == pytest.approx(734.0) and r.fmt == "clf"


def test_5xx_is_error_even_if_logged_as_info_but_4xx_is_not():
    five = parse_line('{"timestamp":"2026-12-13T08:00:00Z","level":"INFO","status":503}')
    four = parse_line('{"timestamp":"2026-12-13T08:00:00Z","level":"INFO","status":404}')
    assert five.is_error and not four.is_error


def test_naive_timestamp_is_treated_as_utc():
    assert parse_timestamp("2026-12-13 08:00:00") == parse_timestamp("2026-12-13T08:00:00Z")


@pytest.mark.parametrize("line", ["garbage", "{not json", '{"service":"x"}', "[]"])
def test_bad_lines_raise(line):
    with pytest.raises(ParseError):
        parse_line(line)


def test_parse_lines_reports_errors_with_line_numbers():
    recs, errs = parse_lines(["2026-12-13T08:00:00Z INFO [a] ok", "", "nope"])
    assert len(recs) == 1 and errs == [(3, "unrecognised log format")]
