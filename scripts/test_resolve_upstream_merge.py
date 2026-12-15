#!/usr/bin/env python3
"""冲突裁决器的本地模拟测试，不需要 git 仓库，直接测纯函数。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from resolve_upstream_merge import (  # noqa: E402
    is_ours_owned,
    is_upstream_owned_migration,
    resolve_app_database_version,
    resolve_code_block,
    resolve_generic,
    resolve_strings,
)


def test_same_line_both_modified():
    """场景：同一行双方都改 —— 上游加 bugfix，我方加同步字段，必须两边都保留。"""
    ours = [
        "            config = conversation.config?.let { JsonInstant.encodeToString(it) } ?: \"\",\n",
        "            titleAt = conversation.titleAt,\n",
        "            titleDevice = conversation.titleDevice,\n",
    ]
    theirs = [
        "            config = conversation.config?.let { JsonInstant.encodeToString(it).replaceLoneSurrogates() } ?: \"\",\n",
    ]
    merged = resolve_code_block(ours, theirs)
    text = "".join(merged)
    assert "titleAt = conversation.titleAt" in text, "我方同步字段丢失"
    assert "titleDevice = conversation.titleDevice" in text, "我方同步字段丢失"
    assert "replaceLoneSurrogates" in text, "上游 bugfix 丢失"
    # 同一 key 只能出现一次，否则 Kotlin 编译失败
    assert text.count("config =") == 1, "同一赋值 key 出现多次"
    assert "replaceLoneSurrogates" in [l for l in merged if "config =" in l][0], "同 key 未采用上游版本"
    print("  [PASS] 同一行双方修改：同步字段保留 + 上游修复采用 + 无重复赋值")


def test_upstream_only_addition():
    """场景：上游新增行、我方未动 —— 纳入上游行。"""
    ours = ["val a = 1\n"]
    theirs = ["val a = 1\n", "val upstreamNew = 2\n"]
    merged = "".join(resolve_code_block(ours, theirs))
    assert "val upstreamNew = 2" in merged, "上游新增行丢失"
    print("  [PASS] 上游新增行：已纳入")


def test_ours_only_addition():
    """场景：我方新增行、上游未动 —— 保留我方行。"""
    ours = ["val a = 1\n", "val syncField = 3\n"]
    theirs = ["val a = 1\n"]
    merged = "".join(resolve_code_block(ours, theirs))
    assert "val syncField = 3" in merged, "我方新增行丢失"
    print("  [PASS] 我方新增行：已保留")


def test_full_conflict_markers():
    """场景：完整冲突标记块解析。"""
    text = (
        "fun build() {\n"
        "<<<<<<< HEAD\n"
        "    titleAt = x\n"
        "    titleDevice = y\n"
        "=======\n"
        "    config = z.replaceLoneSurrogates()\n"
        ">>>>>>> upstream/master\n"
        "}\n"
    )
    merged, ok = resolve_generic(text, "app/src/main/java/Foo.kt")
    assert ok, "应能自动裁决"
    assert "<<<<<<<" not in merged and "=======" not in merged and ">>>>>>>" not in merged
    # 关键：标记行的标签（HEAD / upstream/master）绝不能残留为代码
    assert "HEAD" not in merged, "冲突标记 HEAD 残留"
    assert "upstream/master" not in merged, "冲突标记 upstream/master 残留"
    assert "titleAt = x" in merged and "replaceLoneSurrogates" in merged
    print("  [PASS] 完整冲突标记：解析正常且标签无残留")


def test_comma_preserved():
    """场景：同 key 采用上游版本时，我方行尾逗号（后接新增字段）必须保留。"""
    ours = [
        "                messages = JsonInstant.encodeToString(node.messages),\n",
        "                selectIndex = node.selectIndex,\n",
        "                selectAt = node.selectAt,\n",
    ]
    theirs = [
        "                messages = JsonInstant.encodeToString(node.messages).replaceLoneSurrogates(),\n",
        "                selectIndex = node.selectIndex\n",
    ]
    merged_lines = resolve_code_block(ours, theirs)
    merged = "".join(merged_lines)
    assert "selectIndex = node.selectIndex," in merged, "selectIndex 行逗号丢失，会导致 Kotlin 编译失败"
    assert "selectAt = node.selectAt," in merged
    assert "replaceLoneSurrogates" in merged
    # 每行必须独占一行，不能出现两行拼接
    assert any(l.strip() == "selectIndex = node.selectIndex," for l in merged_lines), \
        "selectIndex 行未独占一行"
    print("  [PASS] 同 key 采用上游版本：我方行尾逗号已保留且行结构正确")


def test_strings_union():
    """场景：strings.xml 双方各加不同 key，同名 key 保留我方。"""
    ours = (
        "<resources>\n"
        '    <string name="sync_title">双设备同步</string>\n'
        '    <string name="app_name">RikkaHub</string>\n'
        "</resources>\n"
    )
    theirs = (
        "<resources>\n"
        '    <string name="app_name">RikkaHub Upstream</string>\n'
        '    <string name="new_upstream_feature">New Feature</string>\n'
        "</resources>\n"
    )
    merged, ok = resolve_strings(ours, theirs)
    assert ok
    assert "sync_title" in merged, "我方同步文案丢失"
    assert "new_upstream_feature" in merged, "上游新增文案丢失"
    # 同名 key 保留我方（不出现上游变体）
    assert "RikkaHub Upstream" not in merged, "同名 key 未保留我方"
    print("  [PASS] strings.xml：我方同步文案保留 + 上游新增 key 纳入")


def test_ours_owned_paths():
    """场景：我方专属文件识别。"""
    assert is_ours_owned("app/src/main/java/me/rerere/rikkahub/data/sync/p2p/SyncDiscovery.kt")
    assert is_ours_owned("app/src/test/java/me/rerere/rikkahub/data/sync/p2p/UserMessageSplitTest.kt")
    assert not is_ours_owned("app/src/main/java/me/rerere/rikkahub/data/ai/ChatRequestFactory.kt")
    print("  [PASS] 我方专属文件识别")


def test_add_delete_conflict():
    """场景：新增/删除冲突 —— 我方有内容即保留我方。"""
    # modify/delete 走 stage_content 分支：ours 存在、theirs 为 None → 保留 ours
    # 这里用 resolve_code_block 模拟"一方为空"
    ours = ["val syncOnly = 1\n"]
    theirs = []
    merged = "".join(resolve_code_block(ours, theirs))
    assert "val syncOnly = 1" in merged
    print("  [PASS] 新增/删除冲突：保留我方内容")


def test_upstream_migration_recognized():
    """上游维护的 34->35 迁移不能被我方同步改造吞掉。"""
    assert is_upstream_owned_migration(
        "app/src/main/java/me/rerere/rikkahub/data/db/migrations/Migration_34_35.kt"
    )
    assert not is_upstream_owned_migration(
        "app/src/main/java/me/rerere/rikkahub/data/db/migrations/Migration_35_36.kt"
    )
    print("  [PASS] 上游迁移识别：34->35 采用上游，35->36 保留我方")


def test_app_database_version_max():
    """AppDatabase 版本冲突时取最大值，避免上游旧版本把定制版本降级。"""
    ours = "    version = 37,\n"
    theirs = "    version = 35,\n"
    assert resolve_app_database_version(ours, theirs) == 37
    assert resolve_app_database_version(theirs, ours) == 37
    assert resolve_app_database_version(ours, "    version = 40,\n") == 40
    print("  [PASS] AppDatabase 版本号取双方最大值")


if __name__ == "__main__":
    print("=== 冲突裁决器模拟测试 ===")
    test_same_line_both_modified()
    test_upstream_only_addition()
    test_ours_only_addition()
    test_full_conflict_markers()
    test_comma_preserved()
    test_strings_union()
    test_ours_owned_paths()
    test_add_delete_conflict()
    test_upstream_migration_recognized()
    test_app_database_version_max()
    print("=== 全部通过 ===")
