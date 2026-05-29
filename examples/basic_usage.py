from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from mosslog import mosslog, mossview


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a MossLog local debugging demo.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=8765, type=int)
    parser.add_argument("--seconds", default=60, type=float)
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()

    mossview(host=args.host, port=args.port, open_browser=not args.no_browser)
    mosslog("debug", "agent started", pid="demo")
    mosslog("node", "planner node -> search", input={"question": "整理今天的日志"}, output={"next": "search"})
    mosslog(
        "llm",
        "openai response received",
        model="gpt-4o",
        duration_ms=1420,
        input=[{"role": "user", "content": "整理今天的日志"}],
        output={"role": "assistant", "content": "我会先读取记录，然后再为你整理。"},
        tool_call={"name": "read_daily_records", "arguments": {"date": "2026-05-30"}},
        usage={"prompt_tokens": 842, "completion_tokens": 442},
    )
    mosslog("tool", "read_daily_records", output=["09:20 整理 agent 日志需求", "10:05 测试 OpenAI SDK 调用"])

    try:
        raise ValueError("Expecting property name enclosed in double quotes")
    except ValueError as exc:
        mosslog("error", "failed to parse model output", error=exc)

    print(f"MossLog viewer: http://{args.host}:{args.port}")
    time.sleep(args.seconds)


if __name__ == "__main__":
    main()
