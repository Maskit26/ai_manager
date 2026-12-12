from ai_seller_core.dialog.settings import contains_any_phrase


def test_contains_any_phrase_uses_case_insensitive_substrings() -> None:
    assert contains_any_phrase("Please STOP the automation", ["stop"])
    assert not contains_any_phrase("continue", ["stop"])
    assert not contains_any_phrase("stop", [])
