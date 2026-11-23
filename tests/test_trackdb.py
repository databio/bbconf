from bbconf.helpers import trackdb_value


def test_trackdb_value_is_one_capped_line():
    value = trackdb_value("total RNA at\n\nbigDataUrl\thttps://evil.example/a.bb", 76)
    assert "\n" not in value and "\t" not in value
    assert trackdb_value("total RNA at\ndiagnosis", 17) == "total RNA at diag"
    assert len(trackdb_value("x" * 200, 76)) == 76


def test_trackdb_value_drops_trailing_backslash():
    assert trackdb_value("ab \\\\ \\", 17) == "ab"
    assert trackdb_value("a" * 16 + "\\" + "b", 17) == "a" * 16
