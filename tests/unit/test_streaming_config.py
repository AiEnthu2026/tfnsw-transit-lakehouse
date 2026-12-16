import yaml


def test_streaming_feeds_config_is_valid(bundle_root):
    with open(bundle_root / "config" / "streaming_feeds.yml") as f:
        cfg = yaml.safe_load(f)

    assert {"secret_scope", "send_secret", "max_consecutive_failures"} <= cfg["publish"].keys(), \
        "FAIL: publish section is missing required settings"
    assert {"secret_scope", "listen_secret", "group_id", "max_offsets_per_trigger"} <= cfg["consume"].keys(), \
        "FAIL: consume section is missing required settings"
    for feed_type, feed in cfg["feeds"].items():
        assert feed.get("topic"), f"FAIL: {feed_type} has no topic"
        assert feed.get("key_expr"), f"FAIL: {feed_type} has no key_expr"
    print("PASS: streaming feeds config has the required settings")