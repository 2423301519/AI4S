#!/usr/bin/env python3
"""
QQ 群消息 LLM 自动分类评测脚本（单文件、零第三方依赖）

支持评测流程：
    1. 抽样真实消息：
       python eval_classifier.py sample --limit 100
    2. 基线预标注（生成金标准，可人工微调 eval_dataset.json）：
       python eval_classifier.py annotate --model deepseek:deepseek-chat
    3. 多模型对比评测（支持 Ollama 与 DeepSeek 混测、batch_size 对照）：
       python eval_classifier.py run --models ollama:qwen2.5:0.5b,ollama:gpt-oss:20b,ollama:qwen3.6:35b-a3b,deepseek:deepseek-chat --batch-sizes 1,10
"""

from __future__ import annotations

import argparse
import json
import os
import random
import re
import sqlite3
import sys
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

DEFAULT_DB = Path("qq_group_messages.db")
DEFAULT_CONFIG = Path("qq_monitor_config.json")
DEFAULT_DATASET = Path("eval_dataset.json")
DEFAULT_REPORT = Path("eval_report.json")
DEFAULT_CATEGORIES = ["重要进展", "bug反馈", "负面情绪", "无价值信息"]
OLLAMA_BASE_URL = "http://127.0.0.1:11434/v1"
DEEPSEEK_BASE_URL = "https://api.deepseek.com/v1"


@dataclass(frozen=True)
class ModelSpec:
    provider: str  # ollama | deepseek
    model: str
    base_url: str
    api_key: str

    @property
    def label(self) -> str:
        return f"{self.provider}:{self.model}"


def load_deepseek_key(config_path: Path) -> str:
    env_key = os.getenv("DEEPSEEK_API_KEY", "").strip()
    if env_key:
        return env_key
    if config_path.exists():
        try:
            cfg = json.loads(config_path.read_text(encoding="utf-8"))
            key = str((cfg.get("llm") or {}).get("api_key") or "").strip()
            if key:
                return key
        except Exception:
            pass
    return ""


def parse_model_spec(raw: str, deepseek_key: str, ollama_url: str) -> ModelSpec:
    if ":" not in raw:
        raise ValueError(f"模型格式应为 provider:model，例如 ollama:qwen2.5:0.5b 或 deepseek:deepseek-chat，实际: {raw}")
    provider, model = raw.split(":", 1)
    provider = provider.strip().lower()
    model = model.strip()
    if provider == "ollama":
        return ModelSpec(provider="ollama", model=model, base_url=ollama_url.rstrip("/"), api_key="ollama")
    if provider == "deepseek":
        if not deepseek_key:
            raise ValueError("使用 deepseek 模型需设置 DEEPSEEK_API_KEY 环境变量或在 qq_monitor_config.json 中填写 llm.api_key")
        return ModelSpec(provider="deepseek", model=model, base_url=DEEPSEEK_BASE_URL, api_key=deepseek_key)
    raise ValueError(f"不支持的 provider: {provider}（仅支持 ollama / deepseek）")


def build_system_prompt(categories: list[str]) -> str:
    cats = "、".join(categories)
    return (
        "你是一个精准的 QQ 群消息分类助手。"
        f"请将每条消息归类到以下唯一分类之一：[{cats}]。\n"
        "分类参考：\n"
        "- 重要进展：版本发布、功能上线、关键决策、里程碑同步、重要公告\n"
        "- bug反馈：报错日志、功能异常、崩溃、复现步骤、缺陷反馈\n"
        "- 负面情绪：抱怨、吐槽、愤怒、催促不满、消极情绪宣泄\n"
        "- 无价值信息：纯表情、复读、打招呼、无关闲聊、水群\n"
        "严格返回 JSON 数组，不要输出任何额外解释，格式如下：\n"
        '[{"id": 123, "category": "分类名", "reason": "不超过20字的简短理由", "confidence": 0.9}]'
    )


def extract_json_array(text: str) -> list[dict[str, Any]]:
    cleaned = text.strip()
    if cleaned.startswith("```"):
        lines = cleaned.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        cleaned = "\n".join(lines).strip()
    try:
        parsed = json.loads(cleaned)
    except json.JSONDecodeError:
        start = cleaned.find("[")
        end = cleaned.rfind("]")
        if start == -1 or end == -1 or end <= start:
            raise ValueError(f"无合法 JSON 数组: {cleaned[:160]}")
        parsed = json.loads(cleaned[start : end + 1])
    if isinstance(parsed, dict) and isinstance(parsed.get("items"), list):
        parsed = parsed["items"]
    if not isinstance(parsed, list):
        raise ValueError("JSON 根节点不是数组")
    return [x for x in parsed if isinstance(x, dict)]


def clean_cq_content(text: str) -> str:
    """将冗长的 CQ 码简化为可读短文本，避免图片/JSON 长链接干扰小模型。"""
    s = re.sub(r"\[CQ:image,[^\]]*summary=&#91;动画表情&#93;[^\]]*\]", "[动画表情]", text)
    s = re.sub(r"\[CQ:image,[^\]]*\]", "[图片]", s)
    s = re.sub(r"\[CQ:reply,[^\]]*\]", "[回复]", s)
    s = re.sub(r"\[CQ:at,qq=(\d+)[^\]]*\]", r"@\1", s)
    if "[CQ:json," in s:
        m = re.search(r'"title":"([^"]{1,120})"', s)
        if m:
            s = re.sub(r"\[CQ:json,[^\]]*\]", f"[分享卡片:{m.group(1)}]", s)
        else:
            s = re.sub(r"\[CQ:json,[^\]]*\]", "[分享卡片]", s)
    return s.strip()[:300]


def call_llm_batch(
    spec: ModelSpec,
    batch: list[dict[str, Any]],
    categories: list[str],
    timeout: float = 120.0,
) -> tuple[dict[int, dict[str, Any]], dict[str, int], bool, Optional[str]]:
    """
    调用单个批次，返回:
        (by_id_results, token_usage, format_ok, error_msg)
    """
    user_items = [
        {
            "id": int(item["id"]),
            "group": str(item.get("group_name") or item.get("group_id") or ""),
            "sender": str(item.get("sender_name") or ""),
            "content": clean_cq_content(str(item.get("content") or "")),
        }
        for item in batch
    ]
    payload: dict[str, Any] = {
        "model": spec.model,
        "temperature": 0.1,
        "messages": [
            {"role": "system", "content": build_system_prompt(categories)},
            {"role": "user", "content": json.dumps(user_items, ensure_ascii=False)},
        ],
    }
    headers = {
        "Content-Type": "application/json",
        "User-Agent": "qq-eval/1.0",
    }
    if spec.api_key:
        headers["Authorization"] = f"Bearer {spec.api_key}"

    req = urllib.request.Request(
        f"{spec.base_url}/chat/completions",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers=headers,
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            resp_data = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {}, {"prompt_tokens": 0, "completion_tokens": 0}, False, str(exc)

    usage = resp_data.get("usage") or {}
    tokens = {
        "prompt_tokens": int(usage.get("prompt_tokens") or 0),
        "completion_tokens": int(usage.get("completion_tokens") or 0),
    }
    choices = resp_data.get("choices") or []
    if not choices:
        return {}, tokens, False, "返回无 choices"
    content = str((choices[0].get("message") or {}).get("content") or "")

    try:
        parsed = extract_json_array(content)
    except Exception as exc:
        return {}, tokens, False, str(exc)

    allowed = set(categories)
    expected_ids = {int(item["id"]) for item in batch}
    by_id: dict[int, dict[str, Any]] = {}
    valid_cat_count = 0
    for row in parsed:
        try:
            rid = int(row["id"])
        except (KeyError, TypeError, ValueError):
            continue
        if rid not in expected_ids:
            continue
        cat = str(row.get("category") or "").strip()
        is_valid_cat = cat in allowed
        if is_valid_cat:
            valid_cat_count += 1
        by_id[rid] = {
            "category": cat if is_valid_cat else categories[-1],
            "raw_category": cat,
            "reason": str(row.get("reason") or "").strip()[:120],
            "valid_cat": is_valid_cat,
        }

    format_ok = (len(by_id) == len(expected_ids)) and (valid_cat_count == len(expected_ids))
    return by_id, tokens, format_ok, None


# ============================================================================
# 子命令 1：从 SQLite 抽样真实群消息
# ============================================================================


def cmd_sample(args: argparse.Namespace) -> None:
    if not args.db.exists():
        print(f"[错误] 找不到数据库文件: {args.db}", file=sys.stderr)
        sys.exit(1)

    with sqlite3.connect(str(args.db)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT m.id, m.group_id, COALESCE(g.group_name, '') AS group_name,
                   m.sender_name, m.raw_message, m.timestamp
            FROM messages m
            LEFT JOIN groups g ON m.self_id = g.self_id AND m.group_id = g.group_id
            WHERE TRIM(m.raw_message) != ''
            ORDER BY m.timestamp DESC
            LIMIT ?
            """,
            (args.pool_size,),
        ).fetchall()

    if not rows:
        print("[提示] 数据库中暂无非空群消息，请先运行 qq_group_monitor.py 收集一段消息后再抽样。")
        return

    rng = random.Random(args.seed)
    items = [dict(r) for r in rows]
    if len(items) > args.limit:
        items = rng.sample(items, args.limit)
    items.sort(key=lambda x: x["id"])

    dataset = {
        "categories": DEFAULT_CATEGORIES,
        "items": [
            {
                "id": int(x["id"]),
                "group_id": int(x["group_id"]),
                "group_name": str(x["group_name"]),
                "sender_name": str(x["sender_name"]),
                "content": str(x["raw_message"]),
                "label": "",
                "label_reason": "",
            }
            for x in items
        ],
    }
    args.output.write_text(json.dumps(dataset, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"[完成] 已从 {len(rows)} 条候选消息中抽样 {len(items)} 条保存到 {args.output}")


# ============================================================================
# 子命令 2：基线模型预标注
# ============================================================================


def cmd_annotate(args: argparse.Namespace) -> None:
    if not args.dataset.exists():
        print(f"[错误] 找不到评测集: {args.dataset}，请先执行 sample", file=sys.stderr)
        sys.exit(1)

    data = json.loads(args.dataset.read_text(encoding="utf-8"))
    categories: list[str] = data.get("categories") or DEFAULT_CATEGORIES
    items: list[dict[str, Any]] = data.get("items") or []

    spec = parse_model_spec(args.model, load_deepseek_key(args.config), args.ollama_url)
    pending = [x for x in items if args.overwrite or not x.get("label")]
    print(f"[预标注] 使用 {spec.label} 标注 {len(pending)}/{len(items)} 条消息（batch_size={args.batch_size}）...")

    done = 0
    for i in range(0, len(pending), args.batch_size):
        batch = pending[i : i + args.batch_size]
        by_id, _, ok, err = call_llm_batch(spec, batch, categories, timeout=args.timeout)
        if err:
            print(f"  [警告] 批次 {i // args.batch_size + 1} 失败: {err}")
            continue
        for item in batch:
            res = by_id.get(int(item["id"]))
            if res:
                item["label"] = res["category"]
                item["label_reason"] = res["reason"]
                done += 1
        print(f"  进度: {done}/{len(pending)} (batch_ok={ok})")

    args.dataset.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"[完成] 预标注已写入 {args.dataset}。建议快速人工复核 label 后再运行 run 评测。")


# ============================================================================
# 子命令 3：多模型对比评测
# ============================================================================


def compute_metrics(
    gold_items: list[dict[str, Any]],
    preds: dict[int, str],
    categories: list[str],
) -> dict[str, Any]:
    total = len(gold_items)
    correct = 0
    per_cat: dict[str, dict[str, int]] = {
        c: {"tp": 0, "fp": 0, "fn": 0, "support": 0} for c in categories
    }
    errors: list[dict[str, Any]] = []

    for item in gold_items:
        rid = int(item["id"])
        gold = str(item["label"])
        pred = preds.get(rid, categories[-1])
        if gold not in per_cat:
            continue
        per_cat[gold]["support"] += 1
        if pred == gold:
            correct += 1
            per_cat[gold]["tp"] += 1
        else:
            per_cat[gold]["fn"] += 1
            if pred in per_cat:
                per_cat[pred]["fp"] += 1
            errors.append({
                "id": rid,
                "content": item["content"][:120],
                "gold": gold,
                "pred": pred,
            })

    f1s: list[float] = []
    recalls: dict[str, float] = {}
    for c, m in per_cat.items():
        tp, fp, fn = m["tp"], m["fp"], m["fn"]
        prec = tp / (tp + fp) if (tp + fp) else 0.0
        rec = tp / (tp + fn) if (tp + fn) else 0.0
        f1 = (2 * prec * rec / (prec + rec)) if (prec + rec) else 0.0
        recalls[c] = rec
        if m["support"] > 0:
            f1s.append(f1)

    return {
        "accuracy": correct / total if total else 0.0,
        "macro_f1": sum(f1s) / len(f1s) if f1s else 0.0,
        "recalls": recalls,
        "errors": errors,
    }


def cmd_run(args: argparse.Namespace) -> None:
    if not args.dataset.exists():
        print(f"[错误] 找不到评测集: {args.dataset}", file=sys.stderr)
        sys.exit(1)

    data = json.loads(args.dataset.read_text(encoding="utf-8"))
    categories: list[str] = data.get("categories") or DEFAULT_CATEGORIES
    gold_items = [x for x in (data.get("items") or []) if x.get("label") in categories]
    if not gold_items:
        print("[错误] 评测集中没有已标注 label 的样本，请先执行 annotate 或手动标注。", file=sys.stderr)
        sys.exit(1)

    deepseek_key = load_deepseek_key(args.config)
    specs = [
        parse_model_spec(m.strip(), deepseek_key, args.ollama_url)
        for m in args.models.split(",")
        if m.strip()
    ]
    batch_sizes = [int(b.strip()) for b in args.batch_sizes.split(",") if b.strip()]

    summary_rows: list[dict[str, Any]] = []
    for spec in specs:
        for bs in batch_sizes:
            print(f"\n[评测] 模型={spec.label} | batch_size={bs} | 样本数={len(gold_items)}")
            preds: dict[int, str] = {}
            total_batches = 0
            ok_batches = 0
            prompt_tokens = 0
            completion_tokens = 0
            t0 = time.perf_counter()

            for i in range(0, len(gold_items), bs):
                batch = gold_items[i : i + bs]
                total_batches += 1
                by_id, tokens, ok, err = call_llm_batch(spec, batch, categories, timeout=args.timeout)
                prompt_tokens += tokens["prompt_tokens"]
                completion_tokens += tokens["completion_tokens"]
                if ok and not err:
                    ok_batches += 1
                for item in batch:
                    rid = int(item["id"])
                    if rid in by_id:
                        preds[rid] = by_id[rid]["category"]

            elapsed = time.perf_counter() - t0
            metrics = compute_metrics(gold_items, preds, categories)
            row = {
                "model": spec.label,
                "batch_size": bs,
                "format_ok_rate": ok_batches / total_batches if total_batches else 0.0,
                "accuracy": metrics["accuracy"],
                "macro_f1": metrics["macro_f1"],
                "recalls": metrics["recalls"],
                "elapsed_sec": round(elapsed, 2),
                "sec_per_1k": round(elapsed / len(gold_items) * 1000, 1),
                "prompt_tokens": prompt_tokens,
                "completion_tokens": completion_tokens,
                "error_count": len(metrics["errors"]),
                "sample_errors": metrics["errors"][:15],
            }
            summary_rows.append(row)
            print(
                f"  -> 格式合规={row['format_ok_rate']*100:.1f}% | "
                f"Acc={row['accuracy']*100:.1f}% | Macro-F1={row['macro_f1']*100:.1f}% | "
                f"耗时={row['elapsed_sec']}s ({row['sec_per_1k']}s/千条)"
            )

    # 打印 Markdown 对比汇总表
    print("\n" + "=" * 96)
    header = (
        f"| {'模型':<26} | {'BS':>2} | {'格式率':>6} | {'Acc':>6} | {'F1':>6} | "
        f"{'进展R':>5} | {'BugR':>5} | {'负面R':>5} | {'秒/千条':>7} |"
    )
    print(header)
    print("|" + "-" * 28 + "|" + "-" * 4 + "|" + ("-" * 8 + "|") * 3 + ("-" * 7 + "|") * 3 + "-" * 9 + "|")
    for r in summary_rows:
        rec = r["recalls"]
        print(
            f"| {r['model']:<26} | {r['batch_size']:>2} | "
            f"{r['format_ok_rate']*100:>5.1f}% | {r['accuracy']*100:>5.1f}% | {r['macro_f1']*100:>5.1f}% | "
            f"{rec.get('重要进展', 0)*100:>4.0f}% | {rec.get('bug反馈', 0)*100:>4.0f}% | "
            f"{rec.get('负面情绪', 0)*100:>4.0f}% | {r['sec_per_1k']:>7.1f} |"
        )
    print("=" * 96)

    args.report.write_text(
        json.dumps({"categories": categories, "results": summary_rows}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"[完成] 详细评测报告与错判明细已保存至 {args.report}")


def main() -> None:
    parser = argparse.ArgumentParser(description="QQ 群消息分类多模型评测脚本")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_sample = sub.add_parser("sample", help="从 SQLite 抽样真实群消息")
    p_sample.add_argument("--db", type=Path, default=DEFAULT_DB)
    p_sample.add_argument("--limit", type=int, default=100, help="抽样条数")
    p_sample.add_argument("--pool-size", type=int, default=2000, help="从最近 N 条中抽样")
    p_sample.add_argument("--seed", type=int, default=42)
    p_sample.add_argument("--output", type=Path, default=DEFAULT_DATASET)

    p_ann = sub.add_parser("annotate", help="用基线模型预标注金标准")
    p_ann.add_argument("--dataset", type=Path, default=DEFAULT_DATASET)
    p_ann.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p_ann.add_argument("--model", type=str, default="deepseek:deepseek-chat")
    p_ann.add_argument("--ollama-url", type=str, default=OLLAMA_BASE_URL)
    p_ann.add_argument("--batch-size", type=int, default=10)
    p_ann.add_argument("--timeout", type=float, default=120.0)
    p_ann.add_argument("--overwrite", action="store_true")

    p_run = sub.add_parser("run", help="运行多模型对比评测")
    p_run.add_argument("--dataset", type=Path, default=DEFAULT_DATASET)
    p_run.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p_run.add_argument(
        "--models",
        type=str,
        default="ollama:qwen2.5:0.5b,ollama:gpt-oss:20b,ollama:qwen3.6:35b-a3b",
        help="逗号分隔的模型列表，如 ollama:qwen2.5:0.5b,deepseek:deepseek-chat",
    )
    p_run.add_argument("--batch-sizes", type=str, default="1,10")
    p_run.add_argument("--ollama-url", type=str, default=OLLAMA_BASE_URL)
    p_run.add_argument("--timeout", type=float, default=120.0)
    p_run.add_argument("--report", type=Path, default=DEFAULT_REPORT)

    args = parser.parse_args()
    if args.cmd == "sample":
        cmd_sample(args)
    elif args.cmd == "annotate":
        cmd_annotate(args)
    elif args.cmd == "run":
        cmd_run(args)


if __name__ == "__main__":
    main()
