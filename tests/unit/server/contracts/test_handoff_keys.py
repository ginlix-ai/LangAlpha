"""The hand-off's Redis keys every build serving one Redis must agree on."""

from src.server.contracts import handoff_keys as keys


def test_the_keys_two_builds_contend_on_keep_their_spelling():
    """A teardown against a provisional dispatch, and a phantom resolution
    against a late admission, are each won by one side only while both
    builds claim under the same key."""
    assert keys.origin_key("X") == "ptc_origin:X"
    assert keys.teardown_tombstone_key("X") == "ptc_rb_tombstone:X"
    assert keys.rb_resolved_key("X") == "ptc_rb_resolved:X"
