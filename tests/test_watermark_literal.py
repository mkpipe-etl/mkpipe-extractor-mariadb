from mkpipe.models import ConnectionConfig
from mkpipe_extractor_mariadb import MariadbExtractor


def _extractor() -> MariadbExtractor:
    return MariadbExtractor(
        ConnectionConfig(
            variant='mariadb', host='h', port=3306, database='db',
            user='u', password='p',
        )
    )


def test_watermark_literal_shifts_utc_to_session_tz():
    literal = _extractor().watermark_literal('2026-12-10 09:11:51.128081+00', None)

    assert literal == (
        "DATE_ADD('2026-12-10 09:11:51.128081', INTERVAL "
        "TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(), NOW()) SECOND)"
    )


def test_naive_watermark_literal_is_quoted():
    assert _extractor().watermark_literal('2026-12-10 09:11:51', None) == "'2026-12-10 09:11:51'"
