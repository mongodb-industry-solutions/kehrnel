from datetime import datetime, timezone

from kehrnel.engine.strategies.openehr.rps_dual.strategy import _bson_size_bytes, _same_opt_content


def test_plan_counts_bson_projection_with_clinical_datetime():
    projection = {
        "_id": "composition::server::1",
        "cn": [{"data": {"value": datetime(2026, 12, 17, tzinfo=timezone.utc)}}],
    }
    assert _bson_size_bytes(projection) > 0


def test_generation_distinguishes_xml_formatting_from_different_opt_content():
    catalog = '<template><id value="A"/><definition><node>one</node></definition></template>'
    reformatted = '<template>\n  <id value="A" />\n  <definition><node>one</node></definition>\n</template>'
    different = '<template><id value="A"/><definition><node>two</node></definition></template>'
    assert _same_opt_content(catalog, reformatted)
    assert not _same_opt_content(catalog, different)
