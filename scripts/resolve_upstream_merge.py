#!/usr/bin/env python3
"""自动合并上游时的冲突裁决器。

设计目标：保留我方双设备同步/稳定性改动的同时，纳入上游的 bugfix 与新功能。
在 merge 产生冲突后运行：python3 scripts/resolve_upstream_merge.py

裁决规则（按文件/冲突块分类）：
1. 我方专属文件清单（同步模块、新增测试、设置页等）—— 整文件保留我方，避免同步功能被覆盖。
2. strings.xml —— 按 string name 合并：双方 key 取并集，同名 key 有差异时保留我方（含同步文案），
   上游新增 key 直接纳入；保证翻译与同步文案都不丢。
3. 通用代码冲突块 —— 逐块做语义合并：
   - 双方都改同一行（如上游加 .replaceLoneSurrogates()、我方加同步字段）：保留双方语句。
   - 上游新增行、我方未动：纳入上游行。
   - 我方新增行、上游未动：保留我方行。
   - 新增/删除冲突：只要我方有内容就保留我方（我方该文件含同步改造）。
4. 无冲突标记但处于 unmerged 状态的文件（modify/delete）：按上述文件的保留策略处理。

退出码 0 表示所有冲突已裁决并可 git add；非 0 表示有无法自动裁决的块（需人工介入）。
"""

from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

# 我方专属：这些文件一旦冲突，整份保留我方版本（ours），因为承载双设备同步核心改造。
OURS_OWNED_PREFIXES = (
    "app/src/main/java/me/rerere/rikkahub/data/sync/p2p/",
    "app/src/main/java/me/rerere/rikkahub/web/routes/Sync",
    "app/src/main/java/me/rerere/rikkahub/ui/pages/setting/SettingSyncPage.kt",
    "app/src/main/java/me/rerere/rikkahub/service/ConversationSession.kt",
    "app/src/main/java/me/rerere/rikkahub/data/db/dao/SyncDAO.kt",
    "app/src/main/java/me/rerere/rikkahub/data/db/entity/Sync",
    # 只列我方真正新增/维护的同步迁移，避免误吞上游新增迁移（如 34->35 的 preview 列）
    "app/src/main/java/me/rerere/rikkahub/data/db/migrations/Migration_35_36.kt",
    "app/src/main/java/me/rerere/rikkahub/data/db/migrations/Migration_36_37.kt",
    "app/src/test/java/me/rerere/rikkahub/data/sync/p2p/",
    "app/src/test/java/me/rerere/rikkahub/service/GenerationStabilityTest.kt",
    "app/src/test/java/me/rerere/rikkahub/web/routes/SyncPushResultTest.kt",
)

# 必须匹配整行（含 HEAD / upstream/master 标签），否则标签会被当代码内容残留。
START = re.compile(r"^<<<<<<<[^\n]*\n?", re.M)
MID = re.compile(r"^=======[^\n]*\n?", re.M)
END = re.compile(r"^>>>>>>>[^\n]*\n?", re.M)


def run(args: list[str]) -> str:
    return subprocess.check_output(args, text=True, errors="replace")


def is_ours_owned(path: str) -> bool:
    return path.startswith(OURS_OWNED_PREFIXES)


def is_upstream_owned_migration(path: str) -> bool:
    """这些迁移由上游维护，冲突时采用上游版本。

    典型场景：上游 3.4.0 在 Migration_34_35 增加 preview 列，
    而我方旧版本把 34->35 用于同步表。若整文件保留我方，
    上游实体字段与数据库结构会不一致，运行时报 Room 校验失败。
    """
    return path.endswith(("Migration_34_35.kt",))


def resolve_app_database_version(ours: str, theirs: str) -> int | None:
    """AppDatabase 版本号取双方最大值，避免上游合并把版本降级。"""
    def extract(text: str) -> int | None:
        m = re.search(r"\bversion\s*=\s*(\d+)", text)
        return int(m.group(1)) if m else None

    a, b = extract(ours), extract(theirs)
    if a is None and b is None:
        return None
    if a is None:
        return b
    if b is None:
        return a
    return max(a, b)


def stage_content(path: str, stage: int) -> str | None:
    """读取 index 中某阶段的 blob（1=base 2=ours 3=theirs）。不存在返回 None。"""
    try:
        return subprocess.check_output(
            ["git", "show", f":{stage}:{path}"], text=True, errors="replace"
        )
    except subprocess.CalledProcessError:
        return None


def norm(line: str) -> str:
    return re.sub(r"\s+", " ", line).strip()


def line_key(line: str) -> str | None:
    """提取语句的赋值 key（赋值号左边），用于识别"同一行双方都改"。

    例如 '  config = foo' -> 'config'；'  titleAt = x,' -> 'titleAt'。
    非赋值行返回 None，退化为整行比较。
    """
    s = line.strip()
    m = re.match(r"^([\w.]+)\s*=", s)
    if m:
        return m.group(1)
    return None


def resolve_code_block(ours: list[str], theirs: list[str]) -> list[str]:
    """逐行语义合并一个冲突块。

    - 以 ours 为基底，保留我方新增的同步字段/语句。
    - 同一赋值 key 双方都改（如同一行上游加 .replaceLoneSurrogates()、我方加同步字段）：
      采用 theirs 的整行（上游 bugfix 优先），避免产生重复赋值导致 Kotlin 编译失败；
      我方在该块的其余同步字段仍完整保留。
    - theirs 中 ours 没有的 key / 语句：作为上游新增内容纳入。
    - 我方独有 key：原样保留。
    """
    theirs_by_key: dict[str, str] = {}
    for line in theirs:
        key = line_key(line)
        if key:
            theirs_by_key[key] = line
    ours_norm = {norm(l) for l in ours if norm(l)}

    result: list[str] = []
    consumed: set[str] = set()
    for line in ours:
        key = line_key(line)
        if key and key in theirs_by_key:
            # 同一 key 双方都改：上游版本优先（含 bugfix），我方其余字段不受影响
            chosen = theirs_by_key[key]
            # 若我方该行以逗号结尾（后面还有我方新增字段）而上 theirs 没有逗号，
            # 补回逗号，否则 Kotlin 参数列表语法错误。保留原行尾换行符。
            if line.rstrip().endswith(",") and not chosen.rstrip().endswith(","):
                eol = "\n" if chosen.endswith("\n") else ""
                chosen = chosen.rstrip() + "," + eol
            result.append(chosen)
            consumed.add(key)
        else:
            result.append(line)

    for line in theirs:
        key = line_key(line)
        if key:
            if key not in consumed:
                result.append(line)
        elif norm(line) and norm(line) not in ours_norm:
            result.append(line)
    return result


def resolve_conversation_repository_block(ours: list[str], theirs: list[str]) -> list[str]:
    """ConversationRepository 专用冲突块裁决。

    上游 3.4.1 引入 appScope 与 withIndexRecovery，我方引入 syncDeleteReporter 与
    删除上报。通用按 key 合并会产生两处非法/重复代码：
    1. 构造参数：我方 syncDeleteReporter 带默认值，若排在 upstream 必填 appScope
       之前，Kotlin 报「default parameter 后不允许非默认参数」⇒ 必填参数必须前置；
    2. deleteConversation：保留我方删除上报，FTS 删除只保留上游 withIndexRecovery
       包裹的那一次，避免裸调用重复执行且绕过索引损坏恢复。
    """
    ours_text = "".join(ours)
    theirs_text = "".join(theirs)

    # 情况 1：构造参数块
    if "syncDeleteReporter" in ours_text and "appScope" in theirs_text:
        required = [l for l in theirs if "appScope" in l]
        optional = [l for l in ours if "syncDeleteReporter" in l]
        if required and optional:
            return required + optional

    # 情况 2：FTS 删除 + 删除上报块
    if "withIndexRecovery" in theirs_text and "deleteConversation" in ours_text:
        kept = [
            l for l in ours
            if not (norm(l) == "messageFtsManager.deleteConversation(conversationId)")
        ]
        return kept + list(theirs)

    return resolve_code_block(ours, theirs)


def resolve_generic(
    text: str,
    path: str,
    block_resolver=resolve_code_block,
) -> tuple[str, bool]:
    """解析并裁决带冲突标记的文本。返回(合并后文本, 是否全部自动裁决)。"""
    fully_auto = True
    out: list[str] = []
    pos = 0
    while True:
        m = START.search(text, pos)
        if not m:
            out.append(text[pos:])
            break
        out.append(text[pos:m.start()])
        mid = MID.search(text, m.end())
        end = END.search(text, m.end())
        if not mid or not end or mid.start() > end.start():
            # 结构异常，保守保留 ours 段之后原文
            out.append(text[m.start():])
            fully_auto = False
            break
        ours = text[m.end():mid.start()].splitlines(keepends=True)
        theirs = text[mid.end():end.start()].splitlines(keepends=True)
        merged = block_resolver(ours, theirs)
        out.extend(merged)
        pos = end.end()
    return "".join(out), fully_auto


def resolve_strings(ours: str, theirs: str) -> tuple[str, bool]:
    """按 string name 合并 strings.xml：保留我方同步文案 + 纳入上游新增 key。"""
    pattern = re.compile(r'<string\s+name="([^"]+)"', re.M)
    theirs_names = {m.group(1): m.start() for m in pattern.finditer(theirs)}
    ours_names = {m.group(1) for m in pattern.finditer(ours)}

    additions: list[str] = []
    for name, start in theirs_names.items():
        if name in ours_names:
            continue
        # 截取该 string 元素（支持单行与多行），到下一个 </string>
        close = theirs.find("</string>", start)
        if close == -1:
            continue
        block = theirs[start:close + len("</string>")]
        # 单行元素通常以 <string ...> 开始，取其整行
        additions.append(block)

    if not additions:
        return ours, True

    # 在 </resources> 前插入上游新增项
    idx = ours.rfind("</resources>")
    if idx == -1:
        return ours, True
    inject = "\n    <!-- 上游新增（自动合并） -->\n    " + "\n    ".join(additions) + "\n"
    return ours[:idx] + inject + ours[idx:], True


def sync_repository_di_args(repo_kt: str, repo_module: str) -> str:
    """ConversationRepository 主构造参数增减后，自动补齐 RepositoryModule 的 get() 数量。

    上游新增必填依赖（如 appScope）而我方又保留 syncDeleteReporter 时，若 DI 少传一个
    get()，Koin 构造会直接崩溃。按实际主构造参数个数同步，避免人工漏改。
    """
    m = re.search(r"class ConversationRepository\((.*?)\)\s*\{", repo_kt, re.S)
    if not m:
        return repo_module
    args = m.group(1)
    count = len(re.findall(r"(?m)^\s*(?:private\s+)?val\s+\w+\s*:", args))
    if count == 0:
        return repo_module
    expected = ", ".join(["get()"] * count)
    lines = repo_module.splitlines(keepends=True)
    for i, line in enumerate(lines):
        if re.match(r"^\s*ConversationRepository\(\s*get\(\)", line):
            eol = "\n" if line.endswith("\n") else ""
            lines[i] = f"        ConversationRepository({expected}){eol}"
            return "".join(lines)
    return repo_module


def main() -> int:
    unmerged = run(["git", "diff", "--name-only", "--diff-filter=U"]).splitlines()
    if not unmerged:
        print("no conflicts")
        return 0

    unresolved: list[str] = []
    for path in unmerged:
        ours = stage_content(path, 2)
        theirs = stage_content(path, 3)
        wt_file = Path(path)
        worktree_text = wt_file.read_text(encoding="utf-8") if wt_file.exists() else ""

        # 上游维护的迁移文件：必须采用上游版本，否则会丢上游新增列（如 preview）
        if is_upstream_owned_migration(path):
            content = theirs if theirs is not None else (ours or "")
            wt_file.write_text(content, encoding="utf-8")
            print(f"[upstream-owned migration] {path}")
            run(["git", "add", "--", path])
            continue

        # AppDatabase：保留我方实体/DAO，同时版本号取双方最大值，避免把版本降级
        if path.endswith("/AppDatabase.kt"):
            version = resolve_app_database_version(ours or worktree_text, theirs or "")
            if version is not None:
                merged = re.sub(
                    r"(\bversion\s*=\s*)\d+",
                    lambda m: m.group(1) + str(version),
                    worktree_text,
                    count=1,
                )
                wt_file.write_text(merged, encoding="utf-8")
                print(f"[app-database version={version}] {path}")
                run(["git", "add", "--", path])
                continue

        # modify/delete 或 add/add 无冲突标记的情况
        if is_ours_owned(path):
            content = ours if ours is not None else (theirs or "")
            wt_file.write_text(content, encoding="utf-8")
            print(f"[ours-owned] {path}")
            run(["git", "add", "--", path])
            continue

        # 冲突标记存在于工作树文件中（index stage 存的是干净的 ours/theirs blob）
        has_markers = "<<<<<<<" in worktree_text and "=======" in worktree_text

        if not has_markers:
            # 无冲突标记：modify/delete → 保留存在的一方（优先 ours）
            content = ours if ours is not None else (theirs or "")
            wt_file.write_text(content, encoding="utf-8")
            print(f"[modify/delete keep ours] {path}")
            run(["git", "add", "--", path])
            continue

        if path.endswith("strings.xml") and ours is not None and theirs is not None:
            merged, ok = resolve_strings(ours, theirs)
        elif path.endswith("/ConversationRepository.kt"):
            merged, ok = resolve_generic(worktree_text, path, resolve_conversation_repository_block)
        else:
            merged, ok = resolve_generic(worktree_text, path)
        wt_file.write_text(merged, encoding="utf-8")
        print(f"[semantic-merge{' FULL' if ok else ' PARTIAL'}] {path}")
        if not ok:
            unresolved.append(path)

        run(["git", "add", "--", path])

    # DI 参数数量与 ConversationRepository 主构造对齐（上游新增依赖时防止少传 get()）
    repo_kt = Path("app/src/main/java/me/rerere/rikkahub/data/repository/ConversationRepository.kt")
    di_kt = Path("app/src/main/java/me/rerere/rikkahub/di/RepositoryModule.kt")
    if repo_kt.exists() and di_kt.exists():
        original_di = di_kt.read_text(encoding="utf-8")
        patched_di = sync_repository_di_args(repo_kt.read_text(encoding="utf-8"), original_di)
        if patched_di != original_di:
            di_kt.write_text(patched_di, encoding="utf-8")
            print("[di-args-sync] RepositoryModule.kt")

    # 为所有已裁决文件执行 add（上面每文件已 add，这里兜底）
    run(["git", "add", "-A"])

    if unresolved:
        print("::error::无法自动裁决的文件: " + ", ".join(unresolved), file=sys.stderr)
        return 2
    print("ALL_CONFLICTS_RESOLVED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
